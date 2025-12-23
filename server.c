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
#define MAX_CLIENTS 16
#define MAX_GROUPS 16
#define MAX_LOGIN 32
#define MAX_GROUP_NAME 32
#define MAX_MSG_LEN 256
#define MQ_SIZE 64
#define CMD_QUEUE_SIZE 128

#define CMD_SEM_NAME "/chat_cmd_sem"
#define NOTIFY_SEM_FMT "/chat_notify_%d"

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

static void init_shared_memory()
{
    int fd = open(SHM_PATH, O_RDWR | O_CREAT, 0666);
    if (fd < 0) { perror("open shm"); exit(1); }
    size_t size = sizeof(SharedMemory);
    if (ftruncate(fd, size) < 0) { perror("ftruncate"); exit(1); }
    void *addr = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (addr == MAP_FAILED) { perror("mmap"); exit(1); }
    close(fd);
    shm = (SharedMemory*)addr;

    pthread_mutexattr_t mattr;
    pthread_mutexattr_init(&mattr);
    pthread_mutexattr_setpshared(&mattr, PTHREAD_PROCESS_SHARED);
    pthread_mutex_init(&shm->mutex, &mattr);

    pthread_mutex_lock(&shm->mutex);
    shm->cmd_head = 0;
    shm->cmd_tail = 0;
    for (int i = 0; i < CMD_QUEUE_SIZE; ++i) {
        shm->cmds[i].reply_code = -1;
    }
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        shm->clients[i].active = 0;
        shm->clients[i].q.head = shm->clients[i].q.tail = 0;
        shm->clients[i].login[0] = '\0';
    }
    for (int i = 0; i < MAX_GROUPS; ++i) {
        shm->groups[i].exists = 0;
        shm->groups[i].name[0] = '\0';
        shm->groups[i].member_count = 0;
        for (int j = 0; j < MAX_CLIENTS; ++j) shm->groups[i].members[j] = -1;
    }
    pthread_mutex_unlock(&shm->mutex);
    sem_unlink(CMD_SEM_NAME);
    cmd_sem = sem_open(CMD_SEM_NAME, O_CREAT | O_EXCL, 0666, 0);
    if (cmd_sem == SEM_FAILED) {
        perror("sem_open cmd_sem");
        exit(1);
    }
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        char name[64];
        snprintf(name, sizeof(name), NOTIFY_SEM_FMT, i);
        sem_unlink(name);
        sem_t *s = sem_open(name, O_CREAT | O_EXCL, 0666, 0);
        if (s == SEM_FAILED) {
            perror("sem_open notify");
        } else {
            sem_close(s);
        }
    }
}

static int find_client_index_by_login(const char *login)
{
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        if (shm->clients[i].active && strncmp(shm->clients[i].login, login, MAX_LOGIN) == 0) return i;
    }
    return -1;
}

static int allocate_client_slot(const char *login)
{
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        if (!shm->clients[i].active) {
            shm->clients[i].active = 1;
            strncpy(shm->clients[i].login, login, MAX_LOGIN-1);
            shm->clients[i].login[MAX_LOGIN-1] = '\0';
            shm->clients[i].q.head = shm->clients[i].q.tail = 0;
            return i;
        }
    }
    return -1;
}

static void free_client_slot(int idx)
{
    if (idx < 0 || idx >= MAX_CLIENTS) return;
    shm->clients[idx].active = 0;
    shm->clients[idx].login[0] = '\0';
    shm->clients[idx].q.head = shm->clients[idx].q.tail = 0;

    for (int g = 0; g < MAX_GROUPS; ++g) {
        if (!shm->groups[g].exists) continue;
        for (int m = 0; m < MAX_CLIENTS; ++m) {
            if (shm->groups[g].members[m] == idx) {
                shm->groups[g].members[m] = -1;
                shm->groups[g].member_count--;
            }
        }
    }
}

static int find_group_by_name(const char *name)
{
    for (int i = 0; i < MAX_GROUPS; ++i) {
        if (shm->groups[i].exists && strncmp(shm->groups[i].name, name, MAX_GROUP_NAME) == 0) return i;
    }
    return -1;
}

static int create_group(const char *name)
{
    for (int i = 0; i < MAX_GROUPS; ++i) {
        if (!shm->groups[i].exists) {
            shm->groups[i].exists = 1;
            strncpy(shm->groups[i].name, name, MAX_GROUP_NAME-1);
            shm->groups[i].name[MAX_GROUP_NAME-1] = '\0';
            shm->groups[i].member_count = 0;
            for (int j = 0; j < MAX_CLIENTS; ++j) shm->groups[i].members[j] = -1;
            return i;
        }
    }
    return -1;
}

static void push_message_to_client(int idx, const Message *m)
{
    if (idx < 0 || idx >= MAX_CLIENTS) return;
    MsgQueue *q = &shm->clients[idx].q;
    int next = (q->tail + 1) % MQ_SIZE;
    if (next == q->head) {
        q->head = (q->head + 1) % MQ_SIZE;
    }
    q->msgs[q->tail] = *m;
    q->tail = next;
    char semname[64];
    snprintf(semname, sizeof(semname), NOTIFY_SEM_FMT, idx);
    sem_t *s = sem_open(semname, 0);
    if (s != SEM_FAILED) {
        sem_post(s);
        sem_close(s);
    } else {
    }
}

static void broadcast_group_system_message(int group_id, const char *text)
{
    Message m;
    memset(&m,0,sizeof(m));
    strncpy(m.from,"[system]", MAX_LOGIN-1);
    m.is_group = 1;
    m.group_id = group_id;
    m.ts = time(NULL);
    strncpy(m.text, text, MAX_MSG_LEN-1);
    for (int j = 0; j < MAX_CLIENTS; ++j) {
        int mem = shm->groups[group_id].members[j];
        if (mem >= 0 && shm->clients[mem].active) {
            push_message_to_client(mem, &m);
        }
    }
}

static void process_command_at(int idx)
{
    Command *c = &shm->cmds[idx];
    memset(c->reply_text, 0, sizeof(c->reply_text));
    c->reply_code = -1;

    if (c->type == CMD_LOGIN) {
        if (find_client_index_by_login(c->sender) >= 0) {
            c->reply_code = 1;
            snprintf(c->reply_text, sizeof(c->reply_text), "login '%s' already in use", c->sender);
        } else {
            int slot = allocate_client_slot(c->sender);
            if (slot < 0) {
                c->reply_code = 2;
                snprintf(c->reply_text, sizeof(c->reply_text), "server: max users reached");
            } else {
                c->reply_code = 0;
                snprintf(c->reply_text, sizeof(c->reply_text), "OK %d", slot);
            }
        }
    } else if (c->type == CMD_LOGOUT) {
        int idxc = find_client_index_by_login(c->sender);
        if (idxc >= 0) {
            free_client_slot(idxc);
            c->reply_code = 0;
            snprintf(c->reply_text, sizeof(c->reply_text), "logged out");
        } else {
            c->reply_code = 1;
            snprintf(c->reply_text, sizeof(c->reply_text), "user not found");
        }
    } else if (c->type == CMD_SEND_PRIV) {
        int src = find_client_index_by_login(c->sender);
        int dst = find_client_index_by_login(c->target);
        if (src < 0) {
            c->reply_code = 2;
            snprintf(c->reply_text, sizeof(c->reply_text), "sender not logged in");
        } else if (dst < 0) {
            c->reply_code = 3;
            snprintf(c->reply_text, sizeof(c->reply_text), "recipient '%s' not found", c->target);
        } else {
            Message m;
            memset(&m,0,sizeof(m));
            strncpy(m.from, c->sender, MAX_LOGIN-1);
            m.is_group = 0;
            m.ts = time(NULL);
            strncpy(m.text, c->text, MAX_MSG_LEN-1);
            push_message_to_client(dst, &m);
            c->reply_code = 0;
            snprintf(c->reply_text, sizeof(c->reply_text), "delivered");
        }
    } else if (c->type == CMD_JOIN_GROUP) {
        int src = find_client_index_by_login(c->sender);
        if (src < 0) {
            c->reply_code = 2;
            snprintf(c->reply_text, sizeof(c->reply_text), "sender not logged in");
        } else {
            int gid = find_group_by_name(c->target);
            if (gid < 0) {
                gid = create_group(c->target);
                if (gid < 0) {
                    c->reply_code = 3;
                    snprintf(c->reply_text, sizeof(c->reply_text), "cannot create group (max groups)");
                    goto finish_join;
                } else {
                }
            }

            int already = 0;
            for (int j = 0; j < MAX_CLIENTS; ++j) {
                if (shm->groups[gid].members[j] == src) { already = 1; break; }
            }
            if (!already) {
                for (int j = 0; j < MAX_CLIENTS; ++j) {
                    if (shm->groups[gid].members[j] == -1) {
                        shm->groups[gid].members[j] = src;
                        shm->groups[gid].member_count++;
                        break;
                    }
                }
            }
            c->reply_code = 0;
            snprintf(c->reply_text, sizeof(c->reply_text), "joined group '%s'", shm->groups[gid].name);

            char notetext[128];
            snprintf(notetext, sizeof(notetext), "user %s joined group %s", c->sender, shm->groups[gid].name);
            broadcast_group_system_message(gid, notetext);
        }
finish_join: ;
    } else if (c->type == CMD_LEAVE_GROUP) {
        int src = find_client_index_by_login(c->sender);
        if (src < 0) {
            c->reply_code = 2;
            snprintf(c->reply_text, sizeof(c->reply_text), "sender not logged in");
        } else {
            int gid = find_group_by_name(c->target);
            if (gid < 0) {
                c->reply_code = 3;
                snprintf(c->reply_text, sizeof(c->reply_text), "group '%s' not found", c->target);
            } else {
                int found = 0;
                for (int j = 0; j < MAX_CLIENTS; ++j) {
                    if (shm->groups[gid].members[j] == src) {
                        shm->groups[gid].members[j] = -1;
                        shm->groups[gid].member_count--;
                        found = 1;
                        break;
                    }
                }
                if (!found) {
                    c->reply_code = 4;
                    snprintf(c->reply_text, sizeof(c->reply_text), "you are not in group '%s'", shm->groups[gid].name);
                } else {
                    c->reply_code = 0;
                    snprintf(c->reply_text, sizeof(c->reply_text), "left group '%s'", shm->groups[gid].name);
                    char notetext[128];
                    snprintf(notetext, sizeof(notetext), "user %s left group %s", c->sender, shm->groups[gid].name);
                    broadcast_group_system_message(gid, notetext);
                }
            }
        }
    } else if (c->type == CMD_SEND_GROUP) {
        int src = find_client_index_by_login(c->sender);
        if (src < 0) {
            c->reply_code = 2;
            snprintf(c->reply_text, sizeof(c->reply_text), "sender not logged in");
        } else {
            int gid = find_group_by_name(c->target);
            if (gid < 0) {
                c->reply_code = 3;
                snprintf(c->reply_text, sizeof(c->reply_text), "group '%s' not found", c->target);
            } else {

                int member = 0;
                for (int j = 0; j < MAX_CLIENTS; ++j) {
                    if (shm->groups[gid].members[j] == src) { member = 1; break; }
                }
                if (!member) {
                    c->reply_code = 4;
                    snprintf(c->reply_text, sizeof(c->reply_text), "you are not in group '%s'", shm->groups[gid].name);
                } else {
                    Message m;
                    memset(&m,0,sizeof(m));
                    strncpy(m.from, c->sender, MAX_LOGIN-1);
                    m.is_group = 1;
                    m.group_id = gid;
                    m.ts = time(NULL);
                    strncpy(m.text, c->text, MAX_MSG_LEN-1);

                    for (int j = 0; j < MAX_CLIENTS; ++j) {
                        int mem = shm->groups[gid].members[j];
                        if (mem >= 0 && shm->clients[mem].active && mem != src) {
                            push_message_to_client(mem, &m);
                        }
                    }
                    c->reply_code = 0;
                    snprintf(c->reply_text, sizeof(c->reply_text), "group message sent");
                }
            }
        }
    } else if (c->type == CMD_WHO) {
        char buf[128];
        buf[0]=0;
        for (int i = 0; i < MAX_CLIENTS; ++i) {
            if (shm->clients[i].active) {
                strncat(buf, shm->clients[i].login, sizeof(buf)-strlen(buf)-1);
                strncat(buf, " ", sizeof(buf)-strlen(buf)-1);
            }
        }
        c->reply_code = 0;
        strncpy(c->reply_text, buf, sizeof(c->reply_text)-1);
    } else if (c->type == CMD_LIST_GROUPS) {
        char buf[256];
        buf[0]=0;
        for (int g = 0; g < MAX_GROUPS; ++g) {
            if (shm->groups[g].exists) {
                strncat(buf, shm->groups[g].name, sizeof(buf)-strlen(buf)-1);
                strncat(buf, "(", sizeof(buf)-strlen(buf)-1);
                char tmp[32];
                snprintf(tmp,sizeof(tmp),"%d", shm->groups[g].member_count);
                strncat(buf,tmp,sizeof(buf)-strlen(buf)-1);
                strncat(buf,") ", sizeof(buf)-strlen(buf)-1);
            }
        }
        c->reply_code = 0;
        strncpy(c->reply_text, buf, sizeof(c->reply_text)-1);
    } else {
        c->reply_code = 999;
        snprintf(c->reply_text, sizeof(c->reply_text), "unknown command");
    }

    if (c->client_sem_name[0] != '\0') {
        sem_t *cs = sem_open(c->client_sem_name, 0);
        if (cs != SEM_FAILED) {
            sem_post(cs);
            sem_close(cs);
        }
    }
}

static Command *pop_command()
{
    Command *ret = NULL;
    pthread_mutex_lock(&shm->mutex);
    if (shm->cmd_head != shm->cmd_tail) {
        ret = &shm->cmds[shm->cmd_head];
        shm->cmd_head = (shm->cmd_head + 1) % CMD_QUEUE_SIZE;
    }
    pthread_mutex_unlock(&shm->mutex);
    return ret;
}

int main()
{
    printf("Starting server...\n");
    init_shared_memory();
    printf("Server ready. Waiting for commands.\n");

    while (1) {
        sem_wait(cmd_sem);
        while (1) {
            pthread_mutex_lock(&shm->mutex);
            if (shm->cmd_head == shm->cmd_tail) {
                pthread_mutex_unlock(&shm->mutex);
                break;
            }
            int idx = (shm->cmd_head) % CMD_QUEUE_SIZE;
            Command copyc;
            copyc = shm->cmds[idx];
            shm->cmds[idx].reply_code = -2;
            shm->cmd_head = (shm->cmd_head + 1) % CMD_QUEUE_SIZE;
            pthread_mutex_unlock(&shm->mutex);
            pthread_mutex_lock(&shm->mutex);
            process_command_at(idx);
            pthread_mutex_unlock(&shm->mutex);
        }
    }

    return 0;
}

