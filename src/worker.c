/* worker.c - runs jobs for the server.
 *
 *   ./worker <server-host> <server-port> [K]
 *
 * Connects to the server, announces K ("HELLO <K>"), then runs up to K jobs
 * at once. One thread and one poll() loop watch: the server connection,
 * a self-pipe written by the SIGCHLD and SIGTERM handlers, and the output
 * pipe of every running job. The poll timeout is the nearest job deadline.
 *
 * A job starts only in run_job(): fork, setpgid(0,0) so the job and
 * everything it starts form one process group, stdout+stderr into one pipe,
 * exec /bin/sh -c <command>. A timeout, a cancel or a SIGTERM kills the
 * whole group with kill(-pgid, SIGKILL), and the worker remembers why
 * (waitpid cannot tell those apart).
 */
#define _GNU_SOURCE
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <time.h>

#include "common.h"

#define MAX_K 64

enum reason { NONE, BY_TIMEOUT, BY_CANCEL, BY_TERM };

struct wjob {
    int used;
    char id[64];
    pid_t pid;                 /* also the process group id */
    int out_fd;                /* read end of the output pipe, -1 at EOF */
    char *buf;                 /* the first OUT_LIMIT bytes of output */
    size_t len;
    long long deadline;        /* monotonic ms */
    int exited;
    int status;                /* from waitpid */
    enum reason why;
};

static struct wjob jobs[MAX_K];
static int K = 1;
static int sock = -1;
static int sigpipe_fd[2];
static volatile sig_atomic_t got_term;

static long long now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000LL + ts.tv_nsec / 1000000;
}

static void on_signal(int sig)
{
    int saved = errno;
    char c = (char)sig;
    if (sig == SIGTERM || sig == SIGINT)
        got_term = 1;
    if (write(sigpipe_fd[1], &c, 1) < 0) { /* the pipe is full: a wake-up is already pending */ }
    errno = saved;
}

static int running_count(void)
{
    int n = 0;
    for (int i = 0; i < K; i++)
        n += jobs[i].used;
    return n;
}

/* The one place that starts a job. */
static void run_job(const char *id, int timeout, const char *cmd)
{
    struct wjob *j = NULL;
    int p[2];

    for (int i = 0; i < K; i++)
        if (!jobs[i].used) {
            j = &jobs[i];
            break;
        }
    if (!j) {
        printf("worker: no free slot for %s (server sent more than K=%d)\n", id, K);
        return;
    }
    if (pipe2(p, O_CLOEXEC) != 0) {
        perror("worker: pipe");
        return;
    }
    pid_t pid = fork();
    if (pid < 0) {
        perror("worker: fork");
        close(p[0]);
        close(p[1]);
        return;
    }
    if (pid == 0) {
        /* child: its own process group, output into the pipe, default signals */
        setpgid(0, 0);
        int devnull = open("/dev/null", O_RDONLY);
        if (devnull >= 0) {
            dup2(devnull, 0);
            close(devnull);
        }
        dup2(p[1], 1);         /* dup2 clears close-on-exec on 1 and 2 */
        dup2(p[1], 2);
        signal(SIGPIPE, SIG_DFL);
        signal(SIGTERM, SIG_DFL);
        signal(SIGINT, SIG_DFL);
        signal(SIGCHLD, SIG_DFL);
        sigset_t none;
        sigemptyset(&none);
        sigprocmask(SIG_SETMASK, &none, NULL);
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        _exit(127);
    }
    setpgid(pid, pid);         /* also here, so a kill right after fork finds the group */
    close(p[1]);               /* the parent only reads */
    fcntl(p[0], F_SETFL, O_NONBLOCK);

    memset(j, 0, sizeof *j);
    j->used = 1;
    snprintf(j->id, sizeof j->id, "%s", id);
    j->pid = pid;
    j->out_fd = p[0];
    j->buf = malloc(OUT_LIMIT);
    j->deadline = now_ms() + timeout * 1000LL;
    printf("worker: started %s (pid %d, timeout %d s): %s\n", id, (int)pid, timeout, cmd);
}

static void kill_job(struct wjob *j, enum reason why)
{
    if (!j->used || j->exited)
        return;
    if (j->why == NONE)
        j->why = why;
    kill(-j->pid, SIGKILL);    /* minus: the whole group, not only the shell */
}

/* Read what the job wrote. EOF closes the pipe. Output beyond OUT_LIMIT is
 * read and dropped, so the job never blocks on a full pipe. */
static void drain_output(struct wjob *j)
{
    char tmp[4096];
    for (;;) {
        ssize_t got = read(j->out_fd, tmp, sizeof tmp);
        if (got > 0) {
            size_t room = OUT_LIMIT - j->len;
            size_t take = (size_t)got < room ? (size_t)got : room;
            memcpy(j->buf + j->len, tmp, take);
            j->len += take;
            continue;
        }
        if (got == 0 || (errno != EAGAIN && errno != EINTR)) {
            close(j->out_fd);
            j->out_fd = -1;
        }
        if (got < 0 && errno == EINTR)
            continue;
        return;
    }
}

/* Reap every child that has ended: the waitpid(-1, ..., WNOHANG) loop. */
static void reap(void)
{
    int st;
    pid_t pid;
    while ((pid = waitpid(-1, &st, WNOHANG)) > 0) {
        for (int i = 0; i < K; i++)
            if (jobs[i].used && jobs[i].pid == pid) {
                jobs[i].exited = 1;
                jobs[i].status = st;
                kill(-pid, SIGKILL);   /* anything it left behind in its group */
            }
    }
}

/* The honest final state. */
static void final_state(const struct wjob *j, char *buf, size_t size)
{
    if (j->why == BY_TIMEOUT)
        snprintf(buf, size, "KILLED TIMEOUT");
    else if (j->why == BY_CANCEL)
        snprintf(buf, size, "CANCELLED");
    else if (j->why == BY_TERM)
        snprintf(buf, size, "KILLED SIGNAL 9");
    else if (WIFEXITED(j->status))
        snprintf(buf, size, "DONE %d", WEXITSTATUS(j->status));
    else if (WIFSIGNALED(j->status))
        snprintf(buf, size, "KILLED SIGNAL %d", WTERMSIG(j->status));
    else
        snprintf(buf, size, "KILLED SIGNAL 9");
}

/* Send REPORT <id> <n> <state> + n bytes, free the slot. */
static void report(struct wjob *j)
{
    char st[64], head[160];
    final_state(j, st, sizeof st);
    snprintf(head, sizeof head, "REPORT %s %zu %s\n", j->id, j->len, st);
    if (sock >= 0 && (write_str(sock, head) != 0 || (j->len && write_all(sock, j->buf, j->len) != 0)))
        printf("worker: could not report %s to the server\n", j->id);
    printf("worker: %s finished: %s\n", j->id, st);
    if (j->out_fd >= 0)
        close(j->out_fd);
    free(j->buf);
    memset(j, 0, sizeof *j);
}

static void report_finished(void)
{
    for (int i = 0; i < K; i++)
        if (jobs[i].used && jobs[i].exited && jobs[i].out_fd < 0)
            report(&jobs[i]);
}

/* SIGTERM or the server is gone: kill every job, reap it, report it (best
 * effort, never a reason to hang), exit. */
static void shutdown_worker(const char *why)
{
    struct timeval tv = { 1, 0 };
    int n = running_count();

    printf("worker: %s, killing %d job(s) and exiting\n", why, n);
    if (sock >= 0)
        setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    for (int i = 0; i < K; i++)
        kill_job(&jobs[i], BY_TERM);
    for (int i = 0; i < K; i++) {
        struct wjob *j = &jobs[i];
        if (!j->used)
            continue;
        if (!j->exited) {
            int st;
            if (waitpid(j->pid, &st, 0) == j->pid) {
                j->exited = 1;
                j->status = st;
            }
        }
        if (j->out_fd >= 0)
            drain_output(j);
        report(j);
    }
    reap();
    if (sock >= 0)
        close(sock);
    fflush(stdout);
    exit(0);
}

/* Lines from the server: RUN <id> <timeout> <command> | CANCEL <id> */
static void handle_server_line(char *line)
{
    char id[64];
    int timeout, used = 0;

    if (sscanf(line, "RUN %63s %d %n", id, &timeout, &used) == 2 && used > 0) {
        run_job(id, timeout, line + used);
    } else if (sscanf(line, "CANCEL %63s", id) == 1) {
        for (int i = 0; i < K; i++)
            if (jobs[i].used && strcmp(jobs[i].id, id) == 0) {
                printf("worker: cancelling %s\n", id);
                kill_job(&jobs[i], BY_CANCEL);
            }
    } else {
        printf("worker: unknown message from the server: %s\n", line);
    }
}

int main(int argc, char **argv)
{
    static char inbuf[MAX_LINE];
    size_t inlen = 0;
    struct sigaction sa;

    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: %s <server-host> <server-port> [K]\n", argv[0]);
        return 1;
    }
    if (argc == 4) {
        K = atoi(argv[3]);
        if (K < 1 || K > MAX_K) {
            fprintf(stderr, "worker: K must be between 1 and %d\n", MAX_K);
            return 1;
        }
    }
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (pipe2(sigpipe_fd, O_CLOEXEC | O_NONBLOCK) != 0) {
        perror("worker: pipe");
        return 1;
    }
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    sock = tcp_connect(argv[1], argv[2]);
    if (sock < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    char hello[32];
    snprintf(hello, sizeof hello, "HELLO %d\n", K);
    if (write_str(sock, hello) != 0) {
        fprintf(stderr, "worker: cannot talk to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], K);

    for (;;) {
        struct pollfd pfd[2 + MAX_K];
        struct wjob *pj[2 + MAX_K];
        int nfd = 0;
        long long now = now_ms(), wait_ms = -1;

        if (got_term)
            shutdown_worker("SIGTERM received");

        pfd[nfd].fd = sock;            pfd[nfd].events = POLLIN; pj[nfd++] = NULL;
        pfd[nfd].fd = sigpipe_fd[0];   pfd[nfd].events = POLLIN; pj[nfd++] = NULL;
        for (int i = 0; i < K; i++) {
            struct wjob *j = &jobs[i];
            if (!j->used)
                continue;
            if (j->out_fd >= 0) {
                pfd[nfd].fd = j->out_fd;
                pfd[nfd].events = POLLIN;
                pj[nfd++] = j;
            }
            if (!j->exited && j->why == NONE) {
                long long left = j->deadline - now;
                if (left < 0)
                    left = 0;
                if (wait_ms < 0 || left < wait_ms)
                    wait_ms = left;
            }
        }

        int r = poll(pfd, (nfds_t)nfd, (int)wait_ms);
        if (r < 0 && errno != EINTR) {
            perror("worker: poll");
            shutdown_worker("poll failed");
        }

        if (r > 0 && (pfd[1].revents & POLLIN)) {
            char tmp[64];
            while (read(sigpipe_fd[0], tmp, sizeof tmp) > 0)
                ;
        }
        reap();

        for (int i = 2; r > 0 && i < nfd; i++)
            if (pfd[i].revents & (POLLIN | POLLHUP | POLLERR))
                drain_output(pj[i]);

        /* time limits */
        now = now_ms();
        for (int i = 0; i < K; i++)
            if (jobs[i].used && !jobs[i].exited && jobs[i].why == NONE && now >= jobs[i].deadline) {
                printf("worker: %s reached its time limit, killing its process group\n", jobs[i].id);
                kill_job(&jobs[i], BY_TIMEOUT);
            }

        report_finished();

        if (r > 0 && (pfd[0].revents & (POLLIN | POLLHUP | POLLERR))) {
            ssize_t got = read(sock, inbuf + inlen, sizeof inbuf - inlen);
            if (got <= 0) {
                if (got < 0 && errno == EINTR)
                    continue;
                close(sock);
                sock = -1;
                shutdown_worker("the server closed the connection");
            }
            inlen += (size_t)got;
            char *nl;
            while ((nl = memchr(inbuf, '\n', inlen)) != NULL) {
                *nl = '\0';
                handle_server_line(inbuf);
                inlen -= (size_t)(nl + 1 - inbuf);
                memmove(inbuf, nl + 1, inlen);
            }
            if (inlen == sizeof inbuf) {
                printf("worker: line from the server too long, dropped\n");
                inlen = 0;
            }
        }
    }
}
