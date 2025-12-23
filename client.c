#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <errno.h>

#define SHM_PATH "/tmp/chat_shm_file"
#define CMD_SEM_NAME "/chat_cmd_sem"
#define NOTIFY_SEM_FMT "/chat_notify_%d"

#define MAX_CLIENTS 16
#define MAX_GROUPS 16
#define MAX_LOGIN 32
#define MAX_GROUP_NAME 32
#define MAX_MSG_LEN 256
#define MQ_SIZE 64
#define CMD_QUEUE_SIZE 128

typedef enum {
    CMD_LOGIN = 1,
    CMD_LOGOUT,
    CMD_SEND_PRIV,
    CMD_JOIN_GROUP,
    CMD_LEAVE_GROUP,
    CMD_SEND_GROUP,
    CMD_WHO,
    CMD_LIST_GROUPS
} cmd_type_t;

typedef struct {
    char from[MAX_LOGIN];
    char text[MAX_MSG_LEN];
    int is_group;
    int group_id;
    time_t ts;
} Message;

typedef struct {
    Message msgs[MQ_SIZE];
    int head;
    int tail;
} MsgQueue;

typedef struct {
    char login[MAX_LOGIN];
    int active;
    MsgQueue q;
} ClientSlot;

typedef struct {
    char name[MAX_GROUP_NAME];
    int exists;
    int members[MAX_CLIENTS];
    int member_count;
} Group;

typedef struct {
    int type;
    char sender[MAX_LOGIN];
    char target[MAX_LOGIN];
    char text[MAX_MSG_LEN];
    char client_sem_name[64];
    int reply_code;
    char reply_text[128];
} Command;

typedef struct {
    pthread_mutex_t mutex;
    Command cmds[CMD_QUEUE_SIZE];
    int cmd_head;
    int cmd_tail;
    ClientSlot clients[MAX_CLIENTS];
    Group groups[MAX_GROUPS];
} SharedMemory;

static SharedMemory *shm = NULL;
static sem_t *cmd_sem = NULL;

static char my_login[MAX_LOGIN];
static int my_slot = -1;
static sem_t *my_resp_sem = NULL;
static sem_t *my_notify_sem = NULL;
static int running = 1;

static void die(const char *s) { perror(s); exit(1); }

static void open_shared()
{
    int fd = open(SHM_PATH, O_RDWR);
    if (fd < 0) die("open shm (client)");
    size_t size = sizeof(SharedMemory);
    void *addr = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (addr == MAP_FAILED) die("mmap (client)");
    close(fd);
    shm = (SharedMemory*)addr;

    cmd_sem = sem_open(CMD_SEM_NAME, 0);
    if (cmd_sem == SEM_FAILED) die("sem_open cmd");
}

static int enqueue_command_and_wait(Command *c)
{
    pthread_mutex_lock(&shm->mutex);
    int next = (shm->cmd_tail + 1) % CMD_QUEUE_SIZE;
    if (next == shm->cmd_head) {
        pthread_mutex_unlock(&shm->mutex);
        fprintf(stderr, "command queue full\n");
        return -1;
    }
    shm->cmds[shm->cmd_tail] = *c;
    shm->cmds[shm->cmd_tail].reply_code = -1;
    int my_index = shm->cmd_tail;
    shm->cmd_tail = next;
    pthread_mutex_unlock(&shm->mutex);

    sem_post(cmd_sem);

    sem_wait(my_resp_sem);

    pthread_mutex_lock(&shm->mutex);
    Command reply;
    int found = 0;
    for (int i = 0; i < CMD_QUEUE_SIZE; ++i) {
        if (strncmp(shm->cmds[i].client_sem_name, c->client_sem_name, sizeof(c->client_sem_name)) == 0 &&
            shm->cmds[i].reply_code != -1) {
            reply = shm->cmds[i];
            shm->cmds[i].reply_code = -1;
            shm->cmds[i].client_sem_name[0] = '\0';
            found = 1;
            break;
        }
    }
    pthread_mutex_unlock(&shm->mutex);

    if (!found) {
        fprintf(stderr, "no reply found\n");
        return -1;
    }
    strncpy(c->reply_text, reply.reply_text, sizeof(c->reply_text)-1);
    c->reply_code = reply.reply_code;
    return 0;
}

static void *notify_thread_fn(void *arg)
{
    (void)arg;
    while (running) {
        sem_wait(my_notify_sem);
        pthread_mutex_lock(&shm->mutex);
        if (my_slot < 0 || my_slot >= MAX_CLIENTS) {
            pthread_mutex_unlock(&shm->mutex);
            continue;
        }
        MsgQueue *q = &shm->clients[my_slot].q;
        while (q->head != q->tail) {
            Message m = q->msgs[q->head];
            q->head = (q->head + 1) % MQ_SIZE;
            char timestr[64];
            struct tm tm;
            localtime_r(&m.ts, &tm);
            strftime(timestr, sizeof(timestr), "%Y-%m-%d %H:%M:%S", &tm);
            if (m.is_group) {
                pthread_mutex_unlock(&shm->mutex);
                printf("\n[%s] (group %d) %s: %s\n", timestr, m.group_id, m.from, m.text);
                pthread_mutex_lock(&shm->mutex);
            } else {
                pthread_mutex_unlock(&shm->mutex);
                printf("\n[%s] (private) %s: %s\n", timestr, m.from, m.text);
                pthread_mutex_lock(&shm->mutex);
            }
        }
        pthread_mutex_unlock(&shm->mutex);
    }
    return NULL;
}

int main()
{
    printf("Client starting...\n");
    open_shared();

    pid_t pid = getpid();
    char resp_sem_name[64];
    snprintf(resp_sem_name, sizeof(resp_sem_name), "/chat_cli_%d", pid);
    sem_unlink(resp_sem_name);
    my_resp_sem = sem_open(resp_sem_name, O_CREAT | O_EXCL, 0666, 0);
    if (my_resp_sem == SEM_FAILED) die("sem_open resp");

    printf("Enter login: ");
    if (!fgets(my_login, sizeof(my_login), stdin)) exit(1);
    my_login[strcspn(my_login, "\n")] = '\0';
    if (strlen(my_login) == 0) { printf("empty login\n"); exit(1); }

    Command c;
    memset(&c,0,sizeof(c));
    c.type = CMD_LOGIN;
    strncpy(c.sender, my_login, sizeof(c.sender)-1);
    strncpy(c.client_sem_name, resp_sem_name, sizeof(c.client_sem_name)-1);

    if (enqueue_command_and_wait(&c) != 0) {
        fprintf(stderr, "failed to send login\n");
        exit(1);
    }
    if (c.reply_code != 0) {
        fprintf(stderr, "login failed: %s\n", c.reply_text);
        exit(1);
    } else {
        int slot = -1;
        if (sscanf(c.reply_text, "OK %d", &slot) == 1) {
            my_slot = slot;
            printf("Logged in as '%s' (slot %d)\n", my_login, my_slot);
        } else {
            printf("Logged in but cannot parse slot; set to -1\n");
        }
    }

    char notify_name[64];
    snprintf(notify_name, sizeof(notify_name), NOTIFY_SEM_FMT, my_slot);
    my_notify_sem = sem_open(notify_name, 0);
    if (my_notify_sem == SEM_FAILED) die("sem_open notify");

    pthread_t nt;
    pthread_create(&nt, NULL, notify_thread_fn, NULL);

    char line[512];
    printf("Type /help for commands\n");
    while (1) {
        printf("> ");
        if (!fgets(line, sizeof(line), stdin)) break;
        line[strcspn(line, "\n")] = '\0';
        if (strncmp(line, "/help", 5) == 0) {
            printf("Commands:\n");
            printf("/msg <login> <text>\n");
            printf("/join <group>\n");
            printf("/leave <group>\n");
            printf("/gmsg <group> <text>\n");
            printf("/who - list users\n");
            printf("/groups - list groups\n");
            printf("/logout\n");
            continue;
        } else if (strncmp(line, "/msg ", 5) == 0) {
            char to[MAX_LOGIN], txt[256];
            if (sscanf(line+5, "%31s %255[^\n]", to, txt) < 2) {
                printf("usage: /msg <login> <text>\n");
                continue;
            }
            Command cc;
            memset(&cc,0,sizeof(cc));
            cc.type = CMD_SEND_PRIV;
            strncpy(cc.sender, my_login, sizeof(cc.sender)-1);
            strncpy(cc.target, to, sizeof(cc.target)-1);
            strncpy(cc.text, txt, sizeof(cc.text)-1);
            strncpy(cc.client_sem_name, resp_sem_name, sizeof(cc.client_sem_name)-1);
            if (enqueue_command_and_wait(&cc) == 0) {
                printf("server: %s\n", cc.reply_text);
            }
            continue;
        } else if (strncmp(line, "/join ", 6) == 0) {
            char g[MAX_GROUP_NAME];
            if (sscanf(line+6, "%31s", g) < 1) {
                printf("usage: /join <group>\n");
                continue;
            }
            Command cc; memset(&cc,0,sizeof(cc));
            cc.type = CMD_JOIN_GROUP;
            strncpy(cc.sender, my_login, sizeof(cc.sender)-1);
            strncpy(cc.target, g, sizeof(cc.target)-1);
            strncpy(cc.client_sem_name, resp_sem_name, sizeof(cc.client_sem_name)-1);
            if (enqueue_command_and_wait(&cc) == 0) {
                printf("server: %s\n", cc.reply_text);
            }
            continue;
        } else if (strncmp(line, "/leave ", 7) == 0) {
            char g[MAX_GROUP_NAME];
            if (sscanf(line+7, "%31s", g) < 1) {
                printf("usage: /leave <group>\n");
                continue;
            }
            Command cc; memset(&cc,0,sizeof(cc));
            cc.type = CMD_LEAVE_GROUP;
            strncpy(cc.sender, my_login, sizeof(cc.sender)-1);
            strncpy(cc.target, g, sizeof(cc.target)-1);
            strncpy(cc.client_sem_name, resp_sem_name, sizeof(cc.client_sem_name)-1);
            if (enqueue_command_and_wait(&cc) == 0) {
                printf("server: %s\n", cc.reply_text);
            }
            continue;
        } else if (strncmp(line, "/gmsg ", 6) == 0) {
            char g[MAX_GROUP_NAME], txt[256];
            if (sscanf(line+6, "%31s %255[^\n]", g, txt) < 2) {
                printf("usage: /gmsg <group> <text>\n");
                continue;
            }
            Command cc; memset(&cc,0,sizeof(cc));
            cc.type = CMD_SEND_GROUP;
            strncpy(cc.sender, my_login, sizeof(cc.sender)-1);
            strncpy(cc.target, g, sizeof(cc.target)-1);
            strncpy(cc.text, txt, sizeof(cc.text)-1);
            strncpy(cc.client_sem_name, resp_sem_name, sizeof(cc.client_sem_name)-1);
            if (enqueue_command_and_wait(&cc) == 0) {
                printf("server: %s\n", cc.reply_text);
            }
            continue;
        } else if (strcmp(line, "/who") == 0) {
            Command cc; memset(&cc,0,sizeof(cc));
            cc.type = CMD_WHO;
            strncpy(cc.sender, my_login, sizeof(cc.sender)-1);
            strncpy(cc.client_sem_name, resp_sem_name, sizeof(cc.client_sem_name)-1);
            if (enqueue_command_and_wait(&cc) == 0) {
                printf("users: %s\n", cc.reply_text);
            }
            continue;
        } else if (strcmp(line, "/groups") == 0) {
            Command cc; memset(&cc,0,sizeof(cc));
            cc.type = CMD_LIST_GROUPS;
            strncpy(cc.sender, my_login, sizeof(cc.sender)-1);
            strncpy(cc.client_sem_name, resp_sem_name, sizeof(cc.client_sem_name)-1);
            if (enqueue_command_and_wait(&cc) == 0) {
                printf("groups: %s\n", cc.reply_text);
            }
            continue;
        } else if (strcmp(line, "/logout") == 0) {
            Command cc; memset(&cc,0,sizeof(cc));
            cc.type = CMD_LOGOUT;
            strncpy(cc.sender, my_login, sizeof(cc.sender)-1);
            strncpy(cc.client_sem_name, resp_sem_name, sizeof(cc.client_sem_name)-1);
            enqueue_command_and_wait(&cc);
            printf("logged out\n");
            break;
        } else {
            printf("unknown command. Type /help for list\n");
        }
    }

    running = 0;
    if (my_notify_sem) sem_post(my_notify_sem);
    pthread_join(nt, NULL);
    if (my_notify_sem) sem_close(my_notify_sem);
    if (my_resp_sem) {
        sem_close(my_resp_sem);
        char resp_sem_name[64];
        snprintf(resp_sem_name, sizeof(resp_sem_name), "/chat_cli_%d", pid);
        sem_unlink(resp_sem_name);
    }
    return 0;
}

