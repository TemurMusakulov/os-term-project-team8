/* client.c - one request, one answer, exit.
 *
 *   ./client <server-host> <server-port> submit "<command>" <timeout> [priority]
 *   ./client <server-host> <server-port> status <id>
 *   ./client <server-host> <server-port> cancel <id>
 *   ./client <server-host> <server-port> fetch  <id>
 *
 * Exit codes: 0 success; 1 cancel of a finished job, fetch of an unfinished
 * job, a usage error or an error reply; 2 an id the server never issued;
 * 3 cannot connect.
 */
#include "common.h"

static void usage(const char *prog)
{
    fprintf(stderr,
            "usage: %s <host> <port> submit \"<command>\" <timeout> [priority]\n"
            "       %s <host> <port> status|cancel|fetch <id>\n", prog, prog);
    exit(1);
}

static int is_number(const char *s)
{
    if (*s == '\0')
        return 0;
    for (; *s; s++)
        if (*s < '0' || *s > '9')
            return 0;
    return 1;
}

int main(int argc, char **argv)
{
    char req[MAX_LINE], line[MAX_LINE];
    const char *verb;
    struct reader r;
    int fd;

    if (argc < 5)
        usage(argv[0]);
    verb = argv[3];

    if (strcmp(verb, "submit") == 0) {
        if (argc < 6 || argc > 7 || !is_number(argv[5]) || atoi(argv[5]) < 1)
            usage(argv[0]);
        const char *prio = argc == 7 ? argv[6] : "0";
        if (!is_number(prio) || atoi(prio) > 9) {
            fprintf(stderr, "client: priority must be 0-9\n");
            return 1;
        }
        if (strchr(argv[4], '\n') || strlen(argv[4]) == 0 || strlen(argv[4]) > MAX_CMD) {
            fprintf(stderr, "client: the command must be one line of 1-%d bytes\n", MAX_CMD);
            return 1;
        }
        snprintf(req, sizeof req, "SUBMIT %d %d %s\n", atoi(argv[5]), atoi(prio), argv[4]);
    } else if (strcmp(verb, "status") == 0 || strcmp(verb, "cancel") == 0 ||
               strcmp(verb, "fetch") == 0) {
        if (argc != 5 || strchr(argv[4], ' ') || strchr(argv[4], '\n') || strlen(argv[4]) > 60)
            usage(argv[0]);
        snprintf(req, sizeof req, "%s %s\n",
                 verb[0] == 's' ? "STATUS" : verb[0] == 'c' ? "CANCEL" : "FETCH", argv[4]);
    } else {
        usage(argv[0]);
    }

    fd = tcp_connect(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    signal(SIGPIPE, SIG_IGN);
    reader_init(&r, fd);
    if (write_str(fd, req) != 0 || read_line(&r, line, sizeof line) != 1) {
        fprintf(stderr, "client: the server closed the connection\n");
        close(fd);
        return 1;
    }

    size_t ll = strlen(line);
    if (ll >= 8 && strcmp(line + ll - 8, " UNKNOWN") == 0) {
        printf("%s\n", line);
        close(fd);
        return 2;
    }
    if (strncmp(line, "ERR ", 4) == 0) {
        fprintf(stderr, "client: %s\n", line + 4);
        close(fd);
        return 1;
    }

    int code = 0;
    if (verb[0] == 's' && verb[1] == 'u') {             /* submit: "OK <id>" */
        if (strncmp(line, "OK ", 3) != 0) {
            fprintf(stderr, "client: unexpected answer: %s\n", line);
            code = 1;
        } else {
            printf("%s\n", line + 3);
        }
    } else if (verb[0] == 's') {                        /* status */
        printf("%s\n", line);
    } else if (verb[0] == 'c') {                        /* cancel */
        printf("%s\n", line);
        if (ll < 10 || strcmp(line + ll - 10, " CANCELLED") != 0)
            code = 1;
    } else {                                            /* fetch */
        size_t len;
        if (sscanf(line, "OUTPUT %zu", &len) == 1) {
            char *data = malloc(len + 1);
            if (!data || read_exact(&r, data, len) != 0) {
                fprintf(stderr, "client: the output was cut short\n");
                code = 1;
            } else {
                fwrite(data, 1, len, stdout);       /* byte for byte, nothing added */
            }
            free(data);
        } else {
            fprintf(stderr, "%s\n", line);          /* "<id> NOT FINISHED" */
            code = 1;
        }
    }
    close(fd);
    return code;
}
