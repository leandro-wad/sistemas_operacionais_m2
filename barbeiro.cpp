#include <pthread.h>
#include <semaphore.h>

#include <chrono>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <queue>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
using namespace std;

//  Parâmetros da simulação
struct Parametros {
    int cadeiras;
    int chegada_min_ms;
    int chegada_max_ms;
    int atend_min_ms;
    int atend_max_ms;
    int duracao_s;

    static Parametros de_args(int argc, char* argv[]);
    static Parametros de_arquivo(const std::string& caminho);
    void validar() const;
};

Parametros Parametros::de_args(int argc, char* argv[]) {
    if (argc != 7) {
        std::cerr << "Uso: " << argv[0]
                  << " <cadeiras> <chegada_min_ms> <chegada_max_ms>"
                     " <atend_min_ms> <atend_max_ms> <duracao_s>\n"
                  << "  ou: " << argv[0] << " params.txt\n";
        throw std::invalid_argument("numero errado de argumentos");
    }
    return { std::stoi(argv[1]), std::stoi(argv[2]), std::stoi(argv[3]),
             std::stoi(argv[4]), std::stoi(argv[5]), std::stoi(argv[6]) };
}

Parametros Parametros::de_arquivo(const std::string& caminho) {
    std::ifstream f(caminho);
    if (!f) throw std::runtime_error("Nao foi possivel abrir: " + caminho);
    Parametros p;
    if (!(f >> p.cadeiras >> p.chegada_min_ms >> p.chegada_max_ms
            >> p.atend_min_ms >> p.atend_max_ms >> p.duracao_s))
        throw std::runtime_error("Formato do arquivo invalido.");
    return p;
}

void Parametros::validar() const {
    if (cadeiras       <= 0) throw std::invalid_argument("cadeiras <= 0");
    if (chegada_min_ms <= 0) throw std::invalid_argument("chegada_min_ms <= 0");
    if (chegada_max_ms <  chegada_min_ms)
        throw std::invalid_argument("chegada_max_ms < chegada_min_ms");
    if (atend_min_ms   <= 0) throw std::invalid_argument("atend_min_ms <= 0");
    if (atend_max_ms   <  atend_min_ms)
        throw std::invalid_argument("atend_max_ms < atend_min_ms");
    if (duracao_s      <= 0) throw std::invalid_argument("duracao_s <= 0");
}

//  RNG uniforme com instancia thread-local (sem corrida de dados)
static int rand_uniforme(int lo, int hi) {
    thread_local std::mt19937 gen{ std::random_device{}() };
    return std::uniform_int_distribution<int>{ lo, hi }(gen);
}

//  Relogio relativo ao inicio da simulacao
class Relogio {
    using Clock = std::chrono::steady_clock;
    Clock::time_point inicio_ = Clock::now();
public:
    long elapsed_ms() const {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now() - inicio_).count();
    }

    // Retorna "[HH:MM:SS.mmm]"
    std::string timestamp() const {
        long ms  = elapsed_ms();
        int  hh  = static_cast<int>(ms / 3600000);
        int  mm  = static_cast<int>((ms % 3600000) / 60000);
        int  ss  = static_cast<int>((ms % 60000)   / 1000);
        int  mmm = static_cast<int>(ms % 1000);
        char buf[32];
        std::snprintf(buf, sizeof(buf), "[%02d:%02d:%02d.%03d]", hh, mm, ss, mmm);
        return buf;
    }
};

//  Barbearia — estado compartilhado + primitivas de sincronizacao
class Barbearia {
public:
    Barbearia(const Parametros& p, const Relogio& r)
        : params_(p), relogio_(r)
    {
        pthread_mutex_init(&mutex_, nullptr);
        sem_init(&sem_clientes_, 0, 0);
        sem_init(&sem_barbeiro_,  0, 0);
    }

    ~Barbearia() {
        pthread_mutex_destroy(&mutex_);
        sem_destroy(&sem_clientes_);
        sem_destroy(&sem_barbeiro_);
    }

    Barbearia(const Barbearia&)            = delete;
    Barbearia& operator=(const Barbearia&) = delete;

    // Interface do barbeiro

    // Bloqueia ate chegar um cliente; retorna false se a simulacao encerrou.
    bool barbeiro_proximo_cliente(int& id_out) {
        sem_wait(&sem_clientes_);

        pthread_mutex_lock(&mutex_);
        if (!simulacao_ativa_ && fila_.empty()) {
            pthread_mutex_unlock(&mutex_);
            return false;
        }
        id_out         = fila_.front();
        fila_.pop();
        cliente_atual_ = id_out;
        atendendo_     = true;

        imprimir_locked("Barbeiro iniciou atendimento do cliente C"
                        + std::to_string(id_out));
        pthread_mutex_unlock(&mutex_);

        sem_post(&sem_barbeiro_); // libera a thread do cliente
        return true;
    }

    void barbeiro_conclui(int id) {
        pthread_mutex_lock(&mutex_);
        ++cnt_atendidos_;
        atendendo_ = false;
        imprimir_locked("Barbeiro concluiu atendimento do cliente C"
                        + std::to_string(id));
        pthread_mutex_unlock(&mutex_);
    }

    // Interface do cliente

    void cliente_tenta_entrar(int id) {
        pthread_mutex_lock(&mutex_);

        if (static_cast<int>(fila_.size()) < params_.cadeiras) {
            fila_.push(id);
            imprimir_locked("Cliente C" + std::to_string(id)
                            + " chegou e entrou na fila");
            pthread_mutex_unlock(&mutex_);

            sem_post(&sem_clientes_); // acorda o barbeiro
            sem_wait(&sem_barbeiro_); // aguarda ser chamado
        } else {
            ++cnt_desistentes_;
            imprimir_locked("Cliente C" + std::to_string(id)
                            + " chegou, mas desistiu por falta de cadeira");
            pthread_mutex_unlock(&mutex_);
        }
    }

    // Encerramento

    void encerrar() {
        pthread_mutex_lock(&mutex_);
        simulacao_ativa_ = false;
        pthread_mutex_unlock(&mutex_);
        sem_post(&sem_clientes_); // acorda o barbeiro para checar o fim
    }

    // Acessores
    int atendidos()   const { return cnt_atendidos_;   }
    int desistentes() const { return cnt_desistentes_; }

private:
    void imprimir_locked(const std::string& msg) const {
        std::cout << relogio_.timestamp() << ' ' << msg << '\n';

        if (atendendo_)
            std::cout << "Barbeiro: ATENDE C" << cliente_atual_ << '\n';
        else
            std::cout << "Barbeiro: DORME\n";

        // Fila visual
        int tam = static_cast<int>(fila_.size());
        std::cout << "Fila: [";
        for (int i = 0; i < params_.cadeiras; ++i)
            std::cout << (i < tam ? '#' : '.');
        std::cout << "] (" << tam << '/' << params_.cadeiras << ')';

        if (tam > 0) {
            std::cout << " ->";
            std::queue<int> tmp = fila_; // copia para iterar sem desempilhar
            while (!tmp.empty()) { std::cout << " C" << tmp.front(); tmp.pop(); }
        }
        std::cout << '\n';

        std::cout << "Contadores: atendidos=" << cnt_atendidos_
                  << " | desistentes=" << cnt_desistentes_
                  << " | em_espera=" << tam << '\n'
                  << "------------------------------------------------------------\n";
        std::cout.flush();
    }

    const Parametros& params_;
    const Relogio&    relogio_;

    std::queue<int>  fila_;
    bool             atendendo_       = false;
    int              cliente_atual_   = 0;
    int              cnt_atendidos_   = 0;
    int              cnt_desistentes_ = 0;
    bool             simulacao_ativa_ = true;

    pthread_mutex_t  mutex_;
    sem_t            sem_clientes_; // barbeiro dorme aqui ate chegar cliente
    sem_t            sem_barbeiro_; // cliente bloqueia aqui ate ser chamado
};

//  Argumentos das threads
struct ArgsBarbeiro {
    Barbearia*        barbearia;
    const Parametros* params;
};

struct ArgsCliente {
    Barbearia* barbearia;
    int        id;
};

//  Funcoes de thread
void* barbeiro_thread(void* arg) {
    auto* a = static_cast<ArgsBarbeiro*>(arg);
    int id;
    while (a->barbearia->barbeiro_proximo_cliente(id)) {
        int tempo = rand_uniforme(a->params->atend_min_ms, a->params->atend_max_ms);
        std::this_thread::sleep_for(std::chrono::milliseconds(tempo));
        a->barbearia->barbeiro_conclui(id);
    }
    return nullptr;
}

void* cliente_thread(void* arg) {
    auto* a = static_cast<ArgsCliente*>(arg);
    a->barbearia->cliente_tenta_entrar(a->id);
    return nullptr;
}

//  main
int main(int argc, char* argv[]) {
    Parametros params;
    try {
        params = (argc == 2) ? Parametros::de_arquivo(argv[1])
                             : Parametros::de_args(argc, argv);
        params.validar();
    } catch (const std::exception& ex) {
        std::cerr << "Erro nos parametros: " << ex.what() << '\n';
        return 1;
    }

    Relogio   relogio;
    Barbearia barbearia(params, relogio);

    std::cout << "============================================================\n"
              << "  BARBEARIA DO BARBEIRO DORMINHOCO\n"
              << "  Cadeiras: "     << params.cadeiras
              << " | Chegada: "     << params.chegada_min_ms << '-' << params.chegada_max_ms << "ms"
              << " | Atendimento: " << params.atend_min_ms   << '-' << params.atend_max_ms   << "ms"
              << " | Duracao: "     << params.duracao_s      << "s\n"
              << "============================================================\n\n";

    // Thread do barbeiro
    pthread_t    tid_barbeiro;
    ArgsBarbeiro args_barbeiro{ &barbearia, &params };
    pthread_create(&tid_barbeiro, nullptr, barbeiro_thread, &args_barbeiro);

    // Geracao de clientes
    const long duracao_ms = static_cast<long>(params.duracao_s) * 1000L;
    int proximo_id = 1;

    std::vector<pthread_t>   tids;
    std::vector<ArgsCliente> args; // mantido vivo enquanto as threads rodam
    tids.reserve(256);
    args.reserve(256);

    while (relogio.elapsed_ms() < duracao_ms) {
        std::this_thread::sleep_for(std::chrono::milliseconds(
            rand_uniforme(params.chegada_min_ms, params.chegada_max_ms)));

        if (relogio.elapsed_ms() >= duracao_ms) break;

        args.push_back({ &barbearia, proximo_id++ });
        pthread_t tid;
        pthread_create(&tid, nullptr, cliente_thread, &args.back());
        tids.push_back(tid);
    }

    barbearia.encerrar();
    for (pthread_t t : tids) pthread_join(t, nullptr);
    pthread_join(tid_barbeiro, nullptr);

    std::cout << "\n============================================================\n"
              << "  SIMULACAO ENCERRADA\n"
              << "  Clientes atendidos  : " << barbearia.atendidos()   << '\n'
              << "  Clientes desistentes: " << barbearia.desistentes() << '\n'
              << "  Total de clientes   : " << (proximo_id - 1)        << '\n'
              << "============================================================\n";
}