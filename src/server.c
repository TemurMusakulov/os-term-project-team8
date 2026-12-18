/* server.c - the job runner's server.
 *
 *   ./server <port>
 *
 * One thread per connection, so a silent client never blocks another one.
 * A connection whose first line is "HELLO <K>" is a worker; any other
 * connection is a client.
 *
 * All job records live in one table (jobs[]), protected by one mutex.
 * Every change goes through record(): it first appends one line to the
 * journal jobs.log (journal_append waits for fsync), then applies the same
 * line to the table with apply(). Answers are sent only after that.
 * At start the journal is replayed with apply() alone, so the table comes
 * back after a crash or kill -9 (Details 2).
 *
 * Protocol (one line per message, see README.md):
 *   client -> server   SUBMIT <timeout> <priority> <command>   -> OK <id> | ERR <why>
 *                      STATUS <id>                             -> <id> <state>
 *                      CANCEL <id>                             -> <id> CANCELLED | <id> ALREADY FINISHED
 *                      FETCH <id>                              -> OUTPUT <n> + n bytes | <id> NOT FINISHED
 *                      (an id the server never issued)         -> <id> UNKNOWN
 *   worker -> server   HELLO <K>
 *                      REPORT <id> <n> <final state> + n bytes of output
 *   server -> worker   RUN <id> <timeout> <command>
 *                      CANCEL <id>
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <sys/stat.h>
#include <time.h>

#include "common.h"
#include "journal.h"

#define JOURNAL_PATH "jobs.log"
#define OUT_DIR      "out"
#define AGING_SECONDS 5        /* a waiting job gains one priority level every 5 s */
#define MAX_WORKERS  256

enum state { QUEUED, RUNNING, DONE, KILLED_TIMEOUT, KILLED_SIGNAL, CANCELLED };

struct job {
    int n;                     /* the number in T<TEAM>-<n> */
    int timeout;               /* seconds */
    int prio;                  /* 0 (lowest, default) .. 9 (highest) */
    char *cmd;
    enum state state;
    int code;                  /* exit code for DONE, signal for KILLED_SIGNAL */
    int worker;                /* worker id while RUNNING (and after a cancel) */
    time_t queued_at;          /* for aging */
};

struct worker {
    int id;
    int fd;
    int k;                     /* the K it announced */
    int free;                  /* free slots */
    int alive;
    char addr[64];
};

static pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;
static struct job **jobs;      /* jobs[n] for n = 1 .. max_job */
static int max_job, jobs_cap;
static int next_id = 1;
static struct worker workers[MAX_WORKERS];
static int nworkers, next_worker_id = 1;
static int jfd = -1;           /* the journal, open for appending */
static int listen_fd = -1;
static int policy_fifo;        /* 1 = FIFO, 0 = priority with aging (default) */

static void say(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    fputs("server: ", stdout);
    vprintf(fmt, ap);
    fputc('\n', stdout);
    va_end(ap);
}

/* ---------- the job table ---------- */

static int is_finished(enum state s)
{
    return s == DONE || s == KILLED_TIMEOUT || s == KILLED_SIGNAL || s == CANCELLED;
}

static void id_text(int n, char *buf, size_t size)
{
    snprintf(buf, size, "T%d-%d", TEAM, n);
}

/* "T8-7" -> 7 if it is a well-formed id of this team, else 0. */
static int parse_id(const char *s)
{
    int team, n, used = 0;
    if (sscanf(s, "T%d-%d%n", &team, &n, &used) != 2 || s[used] != '\0')
        return 0;
    if (team != TEAM || n <= 0)
        return 0;
    return n;
}

static struct job *find_job(int n)
{
    if (n <= 0 || n > max_job)
        return NULL;
    return jobs[n];
}

/* The job's state as the client prints it, after the id. */
static void state_text(const struct job *j, char *buf, size_t size)
{
    switch (j->state) {
    case QUEUED:         snprintf(buf, size, "QUEUED"); break;
    case RUNNING:        snprintf(buf, size, "RUNNING"); break;
    case DONE:           snprintf(buf, size, "DONE %d", j->code); break;
    case KILLED_TIMEOUT: snprintf(buf, size, "KILLED TIMEOUT"); break;
    case KILLED_SIGNAL:  snprintf(buf, size, "KILLED SIGNAL %d", j->code); break;
    case CANCELLED:      snprintf(buf, size, "CANCELLED"); break;
    }
}

/* apply: change the table according to one journal line. It never writes
 * the journal: at start it replays the file, at run time record() calls it
 * after the line is safe on disk. A line it does not understand is skipped.
 *   SUBMIT <id> <timeout> <priority> <command>
 *   STATE <id> QUEUED | RUNNING <worker> | DONE <code> | KILLED TIMEOUT |
 *              KILLED SIGNAL <sig> | CANCELLED                          */
static void apply(const char *line)
{
    char id[64], word[32], word2[32];
    int n, a, b, used = 0;
    struct job *j;

    if (sscanf(line, "SUBMIT %63s %d %d %n", id, &a, &b, &used) == 3 && used > 0) {
        n = parse_id(id);
        if (n == 0)
            return;
        if (n >= jobs_cap) {
            int cap = jobs_cap ? jobs_cap : 64;
            while (cap <= n)
                cap *= 2;
            jobs = realloc(jobs, (size_t)cap * sizeof *jobs);
            memset(jobs + jobs_cap, 0, (size_t)(cap - jobs_cap) * sizeof *jobs);
            jobs_cap = cap;
        }
        if (jobs[n])
            return;                         /* already known */
        j = calloc(1, sizeof *j);
        j->n = n;
        j->timeout = a;
        j->prio = b;
        j->cmd = strdup(line + used);
        j->state = QUEUED;
        j->queued_at = time(NULL);
        jobs[n] = j;
        if (n > max_job)
            max_job = n;
        if (n >= next_id)
            next_id = n + 1;               /* an id is never issued twice */
        return;
    }

    if (sscanf(line, "STATE %63s %31s", id, word) != 2)
        return;
    j = find_job(parse_id(id));
    if (!j)
        return;
    if (strcmp(word, "QUEUED") == 0) {
        j->state = QUEUED;
        j->worker = 0;
        j->queued_at = time(NULL);
    } else if (strcmp(word, "RUNNING") == 0 && sscanf(line, "STATE %*s RUNNING %d", &a) == 1) {
        j->state = RUNNING;
        j->worker = a;
    } else if (strcmp(word, "DONE") == 0 && sscanf(line, "STATE %*s DONE %d", &a) == 1) {
        j->state = DONE;
        j->code = a;
    } else if (strcmp(word, "CANCELLED") == 0) {
        j->state = CANCELLED;
    } else if (strcmp(word, "KILLED") == 0 && sscanf(line, "STATE %*s KILLED %31s", word2) == 1) {
        if (strcmp(word2, "TIMEOUT") == 0) {
            j->state = KILLED_TIMEOUT;
        } else if (strcmp(word2, "SIGNAL") == 0 &&
                   sscanf(line, "STATE %*s KILLED SIGNAL %d", &a) == 1) {
            j->state = KILLED_SIGNAL;
            j->code = a;
        }
    }
}

/* record: the only way the table changes while the server runs.
 * Journal first (on disk), then the table. Caller holds table_lock. */
static int record(const char *line)
{
    if (journal_append(jfd, line) != 0) {
        say("cannot write the journal: %s", line);
        return -1;
    }
    apply(line);
    return 0;
}

/* set_state: one change of state, as one journal line. */
static int set_state(struct job *j, const char *st)
{
    char line[JOURNAL_LINE], id[32];
    id_text(j->n, id, sizeof id);
    snprintf(line, sizeof line, "STATE %s %s", id, st);
    return record(line);
}

/* ---------- job output: one file per job in out/ ---------- */

static void out_path(int n, char *buf, size_t size)
{
    snprintf(buf, size, OUT_DIR "/T%d-%d", TEAM, n);
}

/* Write the output to out/<id> through a temporary file and fsync, so it is
 * on disk before the job is journalled as finished. */
static int save_output(int n, const char *data, size_t len)
{
    char path[128], tmp[160];
    int fd;

    out_path(n, path, sizeof path);
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return -1;
    if ((len > 0 && write_all(fd, data, len) != 0) || fsync(fd) != 0) {
        close(fd);
        unlink(tmp);
        return -1;
    }
    close(fd);
    return rename(tmp, path);
}

/* ---------- scheduling ---------- */

/* The policy: the next QUEUED job, or NULL.
 * FIFO: the lowest id (the oldest job) first.
 * Priority with aging: highest effective priority first, where the
 * effective priority is the job's priority plus one level for every
 * AGING_SECONDS it has waited, capped at 9; ties go to the oldest job. */
static struct job *policy_next(void)
{
    struct job *best = NULL;
    int best_eff = -1;
    time_t now = time(NULL);

    for (int n = 1; n <= max_job; n++) {
        struct job *j = jobs[n];
        if (!j || j->state != QUEUED)
            continue;
        if (policy_fifo)
            return j;
        int eff = j->prio + (int)((now - j->queued_at) / AGING_SECONDS);
        if (eff > 9)
            eff = 9;
        if (eff > best_eff) {           /* strictly greater: ties keep the older job */
            best = j;
            best_eff = eff;
        }
    }
    return best;
}

static struct worker *find_worker(int id)
{
    for (int i = 0; i < nworkers; i++)
        if (workers[i].id == id && workers[i].alive)
            return &workers[i];
    return NULL;
}

/* While some worker has a free slot and some job is QUEUED, send the job
 * the policy picks to the worker with the most free slots.
 * Caller holds table_lock. */
static void dispatch(void)
{
    for (;;) {
        struct worker *w = NULL;
        for (int i = 0; i < nworkers; i++)
            if (workers[i].alive && workers[i].free > 0 && (!w || workers[i].free > w->free))
                w = &workers[i];
        if (!w)
            return;
        struct job *j = policy_next();
        if (!j)
            return;

        char st[32], id[32], msg[MAX_LINE];
        id_text(j->n, id, sizeof id);
        snprintf(st, sizeof st, "RUNNING %d", w->id);
        if (set_state(j, st) != 0)
            return;
        snprintf(msg, sizeof msg, "RUN %s %d %s\n", id, j->timeout, j->cmd);
        if (write_str(w->fd, msg) != 0) {
            say("worker %d does not answer; job %s back to the queue", w->id, id);
            w->alive = 0;
            set_state(j, "QUEUED");
            continue;
        }
        w->free--;
        say("job %s sent to worker %d (%s)", id, w->id, w->addr);
    }
}

/* ---------- a worker connection ---------- */

static void serve_worker(int fd, struct reader *r, int k, const char *addr)
{
    char line[MAX_LINE];
    struct worker *w;
    int wid;

    pthread_mutex_lock(&table_lock);
    if (nworkers == MAX_WORKERS) {          /* reuse a dead entry */
        int i;
        for (i = 0; i < nworkers && workers[i].alive; i++)
            ;
        if (i == nworkers) {
            pthread_mutex_unlock(&table_lock);
            say("too many workers; refusing %s", addr);
            return;
        }
        w = &workers[i];
    } else {
        w = &workers[nworkers++];
    }
    w->id = wid = next_worker_id++;
    w->fd = fd;
    w->k = w->free = k;
    w->alive = 1;
    snprintf(w->addr, sizeof w->addr, "%s", addr);
    say("worker %d connected from %s, K=%d", wid, addr, k);
    dispatch();
    pthread_mutex_unlock(&table_lock);

    /* REPORT <id> <n> <final state>, then n bytes of output */
    while (read_line(r, line, sizeof line) == 1) {
        char id[64];
        size_t len;
        int used = 0;

        if (sscanf(line, "REPORT %63s %zu %n", id, &len, &used) != 2 || used == 0 || len > OUT_LIMIT) {
            say("worker %d sent a bad line: %s", wid, line);
            break;
        }
        char *out = malloc(len + 1);
        if (!out || read_exact(r, out, len) != 0) {
            free(out);
            break;
        }
        const char *final = line + used;

        pthread_mutex_lock(&table_lock);
        struct job *j = find_job(parse_id(id));
        w = find_worker(wid);
        if (w && w->free < w->k)
            w->free++;
        if (j && j->worker == wid && (j->state == RUNNING || j->state == CANCELLED)) {
            /* output first, on disk; then the journal line; then the table */
            if (save_output(j->n, out, len) != 0)
                say("cannot save the output of %s", id);
            if (j->state == RUNNING) {
                if (set_state(j, final) == 0) {
                    char st[64];
                    state_text(j, st, sizeof st);
                    say("job %s finished: %s", id, st);
                }
            } else {
                say("job %s stopped after its cancel", id);
            }
        }
        dispatch();
        pthread_mutex_unlock(&table_lock);
        free(out);
    }

    /* The worker is gone: its RUNNING jobs go back to the queue. */
    pthread_mutex_lock(&table_lock);
    w = find_worker(wid);
    if (w)
        w->alive = 0;
    for (int n = 1; n <= max_job; n++) {
        struct job *j = jobs[n];
        if (j && j->state == RUNNING && j->worker == wid) {
            char id[32];
            id_text(n, id, sizeof id);
            set_state(j, "QUEUED");
            say("job %s back to the queue (worker %d left)", id, wid);
        }
    }
    say("worker %d disconnected", wid);
    dispatch();
    pthread_mutex_unlock(&table_lock);
}

/* ---------- a client connection ---------- */

static void reply_unknown(int fd, const char *id)
{
    char msg[128];
    snprintf(msg, sizeof msg, "%.64s UNKNOWN\n", id);
    write_str(fd, msg);
}

static void handle_request(int fd, char *line)
{
    char verb[16], id[64], msg[MAX_LINE];
    int timeout, prio, used = 0;
    struct job *j;

    if (sscanf(line, "SUBMIT %d %d %n", &timeout, &prio, &used) == 2 && used > 0) {
        const char *cmd = line + used;
        if (timeout < 1 || prio < 0 || prio > 9 || *cmd == '\0' || strlen(cmd) > MAX_CMD) {
            write_str(fd, "ERR bad submit: timeout must be >= 1, priority 0-9, command non-empty\n");
            return;
        }
        pthread_mutex_lock(&table_lock);
        int n = next_id;
        char jl[JOURNAL_LINE];
        id_text(n, id, sizeof id);
        snprintf(jl, sizeof jl, "SUBMIT %s %d %d %s", id, timeout, prio, cmd);
        char path[128];
        out_path(n, path, sizeof path);
        unlink(path);       /* an old output with this id (jobs.log was deleted) is not this job's */
        if (record(jl) != 0) {               /* not in the journal: no id */
            pthread_mutex_unlock(&table_lock);
            write_str(fd, "ERR the server cannot write its journal\n");
            return;
        }
        say("job %s accepted (timeout %d, priority %d): %s", id, timeout, prio, cmd);
        dispatch();
        pthread_mutex_unlock(&table_lock);
        snprintf(msg, sizeof msg, "OK %s\n", id);   /* answer last */
        write_str(fd, msg);
        return;
    }

    if (sscanf(line, "%15s %63s", verb, id) != 2) {
        write_str(fd, "ERR unknown request\n");
        return;
    }

    if (strcmp(verb, "STATUS") == 0) {
        char st[64];
        pthread_mutex_lock(&table_lock);
        j = find_job(parse_id(id));
        if (j)
            state_text(j, st, sizeof st);
        pthread_mutex_unlock(&table_lock);
        if (!j)
            return reply_unknown(fd, id);
        snprintf(msg, sizeof msg, "%s %s\n", id, st);
        write_str(fd, msg);
    } else if (strcmp(verb, "CANCEL") == 0) {
        const char *answer = "CANCELLED";
        pthread_mutex_lock(&table_lock);
        j = find_job(parse_id(id));
        if (j && is_finished(j->state)) {
            answer = "ALREADY FINISHED";
        } else if (j && j->state == QUEUED) {
            if (set_state(j, "CANCELLED") != 0)
                answer = "NOT CANCELLED";
            else
                say("job %s cancelled while queued", id);
        } else if (j && j->state == RUNNING) {
            struct worker *w = find_worker(j->worker);
            if (set_state(j, "CANCELLED") != 0) {
                answer = "NOT CANCELLED";
            } else {
                /* only the worker can kill it: tell it; it reports back, and
                 * the slot is freed when that report arrives */
                snprintf(msg, sizeof msg, "CANCEL %s\n", id);
                if (w)
                    write_str(w->fd, msg);
                say("job %s cancelled while running; worker %d told to kill it", id, j->worker);
            }
        }
        pthread_mutex_unlock(&table_lock);
        if (!j)
            return reply_unknown(fd, id);
        snprintf(msg, sizeof msg, "%s %s\n", id, answer);
        write_str(fd, msg);
    } else if (strcmp(verb, "FETCH") == 0) {
        char path[128], *data = NULL;
        size_t len = 0;
        int finished;
        pthread_mutex_lock(&table_lock);
        j = find_job(parse_id(id));
        finished = j && is_finished(j->state);
        if (finished) {
            out_path(j->n, path, sizeof path);
            int ofd = open(path, O_RDONLY | O_CLOEXEC);   /* no file: no output */
            data = malloc(OUT_LIMIT);
            if (ofd >= 0) {
                ssize_t got;
                while (len < OUT_LIMIT && (got = read(ofd, data + len, OUT_LIMIT - len)) > 0)
                    len += (size_t)got;
                close(ofd);
            }
        }
        pthread_mutex_unlock(&table_lock);
        if (!j)
            return reply_unknown(fd, id);
        if (!finished) {
            snprintf(msg, sizeof msg, "%s NOT FINISHED\n", id);
            write_str(fd, msg);
            return;
        }
        /* many lines, maybe no final newline: so a length prefix */
        snprintf(msg, sizeof msg, "OUTPUT %zu\n", len);
        if (write_str(fd, msg) == 0 && len > 0)
            write_all(fd, data, len);
        free(data);
    } else {
        write_str(fd, "ERR unknown request\n");
    }
}

struct conn {
    int fd;
    char addr[64];
};

static void *serve_connection(void *arg)
{
    struct conn *c = arg;
    struct reader *r = malloc(sizeof *r);
    char line[MAX_LINE];
    int k;

    reader_init(r, c->fd);
    if (read_line(r, line, sizeof line) == 1) {
        if (sscanf(line, "HELLO %d", &k) == 1 && k >= 1) {
            serve_worker(c->fd, r, k, c->addr);
        } else {
            say("client connected from %s", c->addr);
            do
                handle_request(c->fd, line);
            while (read_line(r, line, sizeof line) == 1);
        }
    }
    close(c->fd);
    free(r);
    free(c);
    return NULL;
}

/* ---------- start, signals, main loop ---------- */

/* SIGTERM and SIGINT are blocked in every thread and taken here. */
static void *signal_thread(void *arg)
{
    sigset_t *set = arg;
    int sig;
    sigwait(set, &sig);
    pthread_mutex_lock(&table_lock);   /* never stop between a journal line and its answer */
    say("%s received, shutting down", sig == SIGTERM ? "SIGTERM" : "SIGINT");
    close(listen_fd);
    fflush(stdout);
    _exit(0);
    return NULL;
}

/* Rebuild the table from jobs.log (Details 2): replay every line with
 * apply() alone, then every job that was RUNNING goes back to QUEUED. */
static void recover(void)
{
    char line[JOURNAL_LINE];
    int replayed = 0, requeued = 0;
    int r = journal_read_open(JOURNAL_PATH);

    while (journal_next(r, line, sizeof line) == 1) {
        apply(line);
        replayed++;
    }
    journal_read_close(r);

    jfd = journal_open(JOURNAL_PATH);
    if (jfd < 0) {
        perror("server: cannot open " JOURNAL_PATH);
        exit(1);
    }
    fcntl(jfd, F_SETFD, FD_CLOEXEC);
    for (int n = 1; n <= max_job; n++)
        if (jobs[n] && jobs[n]->state == RUNNING) {
            set_state(jobs[n], "QUEUED");    /* runs again from the start */
            requeued++;
        }
    if (replayed > 0)
        say("recovered %d jobs from %s (%d journal lines, %d RUNNING jobs requeued), next id T%d-%d",
             max_job, JOURNAL_PATH, replayed, requeued, TEAM, next_id);
}

int main(int argc, char **argv)
{
    sigset_t set;
    pthread_t tid;
    char *end;
    long port;

    if (argc != 2 || (port = strtol(argv[1], &end, 10), *end != '\0') || port < 1 || port > 65535) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);
    const char *pol = getenv("SCHED_POLICY");
    policy_fifo = pol && strcmp(pol, "fifo") == 0;

    if (mkdir(OUT_DIR, 0755) != 0 && errno != EEXIST) {
        perror("server: cannot create " OUT_DIR);
        return 1;
    }
    recover();

    sigemptyset(&set);
    sigaddset(&set, SIGTERM);
    sigaddset(&set, SIGINT);
    pthread_sigmask(SIG_BLOCK, &set, NULL);  /* every thread inherits this */

    listen_fd = tcp_listen((int)port);
    if (listen_fd < 0) {
        fprintf(stderr, "server: cannot listen on port %ld: %s\n", port, strerror(errno));
        return 1;
    }
    pthread_create(&tid, NULL, signal_thread, &set);
    pthread_detach(tid);
    say("listening on port %ld", port);
    say("policy: %s", policy_fifo ? "FIFO" : "priority with aging (+1 level every 5 s waited)");

    for (;;) {
        struct sockaddr_storage sa;
        socklen_t salen = sizeof sa;
        int fd = accept4(listen_fd, (struct sockaddr *)&sa, &salen, SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED || errno == EMFILE || errno == ENFILE)
                continue;
            break;
        }
        struct conn *c = malloc(sizeof *c);
        c->fd = fd;
        c->addr[0] = '\0';
        if (sa.ss_family == AF_INET)
            inet_ntop(AF_INET, &((struct sockaddr_in *)&sa)->sin_addr, c->addr, sizeof c->addr);
        if (pthread_create(&tid, NULL, serve_connection, c) != 0) {
            close(fd);
            free(c);
            continue;
        }
        pthread_detach(tid);
    }
    return 0;
}
