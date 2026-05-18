#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <time.h>
#include <stdarg.h>
#include <fstream>
#include <string>

static int    N            = 5;
static int    SIM_SECS     = 10;
static int    THINK_MIN_MS = 200;
static int    THINK_MAX_MS = 800;

/*  Estados  */
#define PENS  0
#define FOME  1
#define COME  2

static const char* STATE_STR[] = { "PENS", "FOME", "COME" };

/*  Estruturas  */
typedef struct {
    int id;
    int state;
    long meals;
    long long total_think_ms;
    long long total_hungry_ms;
    long long total_eat_ms;
    struct timespec state_since;
} Philosopher;

/*  Variáveis compartilhadas  */
static Philosopher *phils;
static int         *forks;      /* 0 = livre, 1 = ocupado */

static pthread_mutex_t  table_mutex;   
static pthread_cond_t  *can_eat;       

static volatile int sim_running = 1;
static struct timespec sim_start;

/*  Utilitários de tempo  */
static long long elapsed_ms(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    long long ms = (now.tv_sec - sim_start.tv_sec) * 1000LL
                 + (now.tv_nsec - sim_start.tv_nsec) / 1000000LL;
    return ms;
}

static long long diff_ms(const struct timespec *a, const struct timespec *b) {
    return (b->tv_sec - a->tv_sec) * 1000LL
         + (b->tv_nsec - a->tv_nsec) / 1000000LL;
}

static void ms_to_hmsms(long long ms, int *hh, int *mm, int *ss, int *mmm) {
    *mmm = (int)(ms % 1000);
    ms  /= 1000;
    *ss  = (int)(ms % 60);
    ms  /= 60;
    *mm  = (int)(ms % 60);
    *hh  = (int)(ms / 60);
}

/*  Impressão do evento  */
static void print_event(int id, int old_state, int new_state) {
    long long ms = elapsed_ms();
    int hh, mm, ss, mmm;
    ms_to_hmsms(ms, &hh, &mm, &ss, &mmm);

    printf("[%02d:%02d:%02d.%03d] F%d: %s -> %s\n",
           hh, mm, ss, mmm,
           id, STATE_STR[old_state], STATE_STR[new_state]);

    printf("Garfos: ");
    for (int i = 0; i < N; i++)
        printf("[%s]", forks[i] ? "X" : "O");
    printf("\n");

    printf("Filósofos: ");
    for (int i = 0; i < N; i++) {
        if (i) printf(" | ");
        printf("F%d:%s", i, STATE_STR[phils[i].state]);
    }
    printf("\n");

    printf("Refeições: ");
    for (int i = 0; i < N; i++) {
        if (i) printf(" | ");
        printf("F%d:%ld", i, phils[i].meals);
    }
    printf("\n");
    printf("------------------------------------------------------------\n");
    fflush(stdout);
}

static inline int left_fork(int i)  { return i; }
static inline int right_fork(int i) { return (i + 1) % N; }

static int can_philosopher_eat(int i) {
    int l = left_fork(i);
    int r = right_fork(i);
    return (phils[i].state == FOME) && !forks[l] && !forks[r];
}

static void test_neighbors(int i) {
    int left_n  = (i + N - 1) % N;
    int right_n = (i + 1) % N;

    if (can_philosopher_eat(left_n))
        pthread_cond_signal(&can_eat[left_n]);
    if (can_philosopher_eat(right_n))
        pthread_cond_signal(&can_eat[right_n]);
}

/*  Thread do filósofo  */
static int rand_range_ms(void) {
    int range = THINK_MAX_MS - THINK_MIN_MS;
    return THINK_MIN_MS + (range > 0 ? rand() % range : 0);
}

static void sleep_ms(int ms) {
    struct timespec ts;
    ts.tv_sec  = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static void* philosopher_thread(void *arg) {
    int id = *(int*)arg;
    free(arg);

    unsigned int seed = (unsigned int)(id * 1000003 + time(NULL));
    srand(seed);

    while (sim_running) {

        int think_ms = rand_range_ms();
        sleep_ms(think_ms);
        if (!sim_running) break;

        pthread_mutex_lock(&table_mutex);
        {
            struct timespec now;
            clock_gettime(CLOCK_MONOTONIC, &now);
            phils[id].total_think_ms += diff_ms(&phils[id].state_since, &now);

            int old = phils[id].state;
            phils[id].state = FOME;
            clock_gettime(CLOCK_MONOTONIC, &phils[id].state_since);
            print_event(id, old, FOME);

            /* espera poder comer */
            while (!can_philosopher_eat(id) && sim_running)
                pthread_cond_wait(&can_eat[id], &table_mutex);

            if (!sim_running) {
                pthread_mutex_unlock(&table_mutex);
                break;
            }

            clock_gettime(CLOCK_MONOTONIC, &now);
            phils[id].total_hungry_ms += diff_ms(&phils[id].state_since, &now);

            forks[left_fork(id)]  = 1;
            forks[right_fork(id)] = 1;

            old = phils[id].state;
            phils[id].state = COME;
            phils[id].meals++;
            clock_gettime(CLOCK_MONOTONIC, &phils[id].state_since);
            print_event(id, old, COME);
        }
        pthread_mutex_unlock(&table_mutex);

        /*  COME  */
        int eat_ms = rand_range_ms();
        sleep_ms(eat_ms);
        if (!sim_running) {
            /* libera garfos mesmo ao encerrar */
            pthread_mutex_lock(&table_mutex);
            forks[left_fork(id)]  = 0;
            forks[right_fork(id)] = 0;
            phils[id].state = PENS;
            test_neighbors(id);
            pthread_mutex_unlock(&table_mutex);
            break;
        }

        pthread_mutex_lock(&table_mutex);
        {
            struct timespec now;
            clock_gettime(CLOCK_MONOTONIC, &now);
            phils[id].total_eat_ms += diff_ms(&phils[id].state_since, &now);

            forks[left_fork(id)]  = 0;
            forks[right_fork(id)] = 0;

            int old = phils[id].state;
            phils[id].state = PENS;
            clock_gettime(CLOCK_MONOTONIC, &phils[id].state_since);
            print_event(id, old, PENS);

            test_neighbors(id);
        }
        pthread_mutex_unlock(&table_mutex);
    }

    return NULL;
}

/*  main  */
static void parse_file(const char *path) {
    std::ifstream f(path);
    if (!f.is_open()) {
        fprintf(stderr, "Erro: não foi possível abrir '%s'\n", path);
        exit(1);
    }
    std::string line;
    int vals[4], idx = 0;
    while (std::getline(f, line) && idx < 4) {
        if (line.empty() || line[0] == '#') continue;
        vals[idx++] = atoi(line.c_str());
    }
    if (idx < 4) { fprintf(stderr, "Parâmetros insuficientes no arquivo.\n"); exit(1); }
    N            = vals[0];
    SIM_SECS     = vals[1];
    THINK_MIN_MS = vals[2];
    THINK_MAX_MS = vals[3];
}

int main(int argc, char **argv) {
    if (argc == 2) {
        parse_file(argv[1]);
    } else if (argc == 5) {
        N            = atoi(argv[1]);
        SIM_SECS     = atoi(argv[2]);
        THINK_MIN_MS = atoi(argv[3]);
        THINK_MAX_MS = atoi(argv[4]);
    } else {
        fprintf(stderr,
            "Uso:\n"
            "  %s <arquivo_params>\n"
            "  %s <N> <segundos> <ms_min> <ms_max>\n", argv[0], argv[0]);
        return 1;
    }

    if (N < 3) { fprintf(stderr, "N deve ser >= 3\n"); return 1; }
    if (THINK_MIN_MS > THINK_MAX_MS) {
        int t = THINK_MIN_MS; THINK_MIN_MS = THINK_MAX_MS; THINK_MAX_MS = t;
    }

    phils   = (Philosopher*)calloc(N, sizeof(Philosopher));
    forks   = (int*)calloc(N, sizeof(int));
    can_eat = (pthread_cond_t*)malloc(N * sizeof(pthread_cond_t));

    pthread_mutex_init(&table_mutex, NULL);
    for (int i = 0; i < N; i++) {
        phils[i].id    = i;
        phils[i].state = PENS;
        pthread_cond_init(&can_eat[i], NULL);
        clock_gettime(CLOCK_MONOTONIC, &phils[i].state_since);
    }

    /*  banner inicial  */
    printf("╔══════════════════════════════════════════════════════════╗\n");
    printf("║           JANTAR DOS FILÓSOFOS — Simulação               ║\n");
    printf("╠══════════════════════════════════════════════════════════╣\n");
    printf("║  Filósofos  : %-3d                                        ║\n", N);
    printf("║  Duração    : %-3d s                                      ║\n", SIM_SECS);
    printf("║  Pensar/Comer: %d–%d ms                                ║\n", THINK_MIN_MS, THINK_MAX_MS);
    printf("╚══════════════════════════════════════════════════════════╝\n\n");
    fflush(stdout);

    clock_gettime(CLOCK_MONOTONIC, &sim_start);

    /*  cria threads  */
    pthread_t *threads = (pthread_t*)malloc(N * sizeof(pthread_t));
    for (int i = 0; i < N; i++) {
        int *id = (int*)malloc(sizeof(int));
        *id = i;
        pthread_create(&threads[i], NULL, philosopher_thread, id);
    }

    /*  espera duração da simulação  */
    sleep(SIM_SECS);
    sim_running = 0;

    pthread_mutex_lock(&table_mutex);
    for (int i = 0; i < N; i++)
        pthread_cond_broadcast(&can_eat[i]);
    pthread_mutex_unlock(&table_mutex);

    for (int i = 0; i < N; i++)
        pthread_join(threads[i], NULL);

    long long total_ms = elapsed_ms();
    int hh, mm, ss, mmm;
    ms_to_hmsms(total_ms, &hh, &mm, &ss, &mmm);

    printf("\n╔════════════════════════════════════════════════════════════╗\n");
    printf("║                        RESUMO FINAL                        ║\n");
    printf("╠════════════════════════════════════════════════════════════╣\n");
    printf("║  Tempo total de simulação: %02d:%02d:%02d.%03d                    ║\n",
                   hh, mm, ss, mmm);
    printf("╠══════════════╦═══════════╦═══════════╦═══════════╦═════════╣\n");
    printf("║  Filósofo    ║ Refeições ║  Pensando ║ Esperando ║ Comendo ║\n");
    printf("╠══════════════╬═══════════╬═══════════╬═══════════╬═════════╣\n");

    long total_meals = 0;
    for (int i = 0; i < N; i++) {
        total_meals += phils[i].meals;
        printf("║  F%-2d         ║  %-8ld ║ %6lld ms ║ %7lld ms║%6lld ms║\n",
               i, phils[i].meals,
               phils[i].total_think_ms,
               phils[i].total_hungry_ms,
               phils[i].total_eat_ms);
    }
    printf("╠══════════════╩═══════════╩═══════════╩═══════════╩═════════╣\n");
    printf("║  Total de refeições: %-5ld                                 ║\n", total_meals);
    printf("╚════════════════════════════════════════════════════════════╝\n");

    /* ── cleanup ── */
    for (int i = 0; i < N; i++)
        pthread_cond_destroy(&can_eat[i]);
    pthread_mutex_destroy(&table_mutex);
    free(phils); free(forks); free(can_eat); free(threads);

    return 0;
}
