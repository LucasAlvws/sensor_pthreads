/*
 * Analise de dados dos sensores - CityLivingLab
 * Trabalho com pthreads
 *
 * 3 threads:
 *   T1 - le os arquivos JSON, remove duplicatas e empurra cada
 *        registro unico numa fila compartilhada (produtor)
 *   T2 - consome da fila e calcula min/max/media incrementalmente
 *        (consumidor) - roda em paralelo com T1
 *   T3 - escreve log em arquivo (consumidor da fila de logs)
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <float.h>
#include <unistd.h>

#include "cJSON.h"
#include "uthash.h"

#define RECORD_QUEUE_CAP 4096
#define LOG_QUEUE_CAP    2048
#define LOG_MSG_LEN      512
#define TS_LEN           64
#define CITY_LEN         32
#define DEDUP_KEY_LEN    128

typedef struct {
    char city[CITY_LEN];
    char timestamp[TS_LEN];
    double temperature;
    double humidity;
    double airpressure;
    double batterylevel;
    int spreading_factor;
    unsigned char has_temp;
    unsigned char has_hum;
    unsigned char has_press;
    unsigned char has_bat;
    unsigned char has_sf;
} SensorRecord;

typedef struct {
    char city_name[CITY_LEN];

    double min_temp, max_temp;
    char min_temp_time[TS_LEN], max_temp_time[TS_LEN];
    double min_hum, max_hum;
    char min_hum_time[TS_LEN], max_hum_time[TS_LEN];
    double min_press, max_press;
    char min_press_time[TS_LEN], max_press_time[TS_LEN];

    double sum_temp, sum_hum, sum_press;
    int count_temp, count_hum, count_press;

    double first_bat, last_bat;
    char first_bat_time[TS_LEN], last_bat_time[TS_LEN];

    char first_date[TS_LEN], last_date[TS_LEN];

    int sf_used[13];
    int total_records;
} CityStats;

// entrada da hash usada pra detectar duplicata (cidade|timestamp)
typedef struct DedupEntry {
    char key[DEDUP_KEY_LEN];
    UT_hash_handle hh;
} DedupEntry;

static CityStats g_stats[2]; // 0 = Caxias, 1 = Bento
static int g_total_records = 0; // contador global de registros unicos enviados pra fila

static const char *g_filenames[] = {
    "senzemo_cx_bg.json",
    "mqtt_senzemo_cx_bg.json"
};
static int g_file_records[2] = {0, 0};
static int g_file_added_cx[2] = {0, 0};
static int g_file_added_bg[2] = {0, 0};
static int g_total_dupes = 0;
static int g_current_file_idx = 0;

static DedupEntry *g_dedup_table = NULL;

// fila produtor-consumidor entre T1 (leitura) e T2 (calculo)
static SensorRecord g_record_queue[RECORD_QUEUE_CAP];
static int g_record_head = 0;
static int g_record_tail = 0;
static pthread_mutex_t g_record_mutex = PTHREAD_MUTEX_INITIALIZER;
static sem_t g_record_items_sem;  // conta registros disponiveis pra consumir
static sem_t g_record_space_sem;  // conta espaco livre na fila (backpressure)
static volatile int g_reader_done = 0;

// fila de logs (produtor: qualquer thread, consumidor: T3)
static pthread_mutex_t g_log_mutex = PTHREAD_MUTEX_INITIALIZER;
static sem_t g_log_sem;
static char g_log_queue[LOG_QUEUE_CAP][LOG_MSG_LEN];
static int g_log_head = 0;
static int g_log_tail = 0;
static volatile int g_logger_active = 1;

// retorna 1 se inseriu (novo), 0 se ja existia
static int hash_insert(const char *key)
{
    DedupEntry *e = NULL;
    HASH_FIND_STR(g_dedup_table, key, e);
    if (e) return 0;

    e = malloc(sizeof(DedupEntry));
    if (!e) return 0;
    strncpy(e->key, key, sizeof(e->key) - 1);
    e->key[sizeof(e->key) - 1] = '\0';
    HASH_ADD_STR(g_dedup_table, key, e);
    return 1;
}

static void hash_free(void)
{
    DedupEntry *cur, *tmp;
    HASH_ITER(hh, g_dedup_table, cur, tmp) {
        HASH_DEL(g_dedup_table, cur);
        free(cur);
    }
}

static double now_seconds(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

// monta "[YYYY-MM-DD HH:MM:SS.mmm] " no inicio do buffer
static int put_log_timestamp(char *buf, size_t buf_size)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm_info;
    localtime_r(&ts.tv_sec, &tm_info);
    int off = (int)strftime(buf, 32, "[%Y-%m-%d %H:%M:%S", &tm_info);
    off += snprintf(buf + off, buf_size - off, ".%03ld] ", ts.tv_nsec / 1000000);
    return off;
}

static void log_message(const char *fmt, ...)
{
    char msg[LOG_MSG_LEN];
    int off = put_log_timestamp(msg, sizeof(msg));

    va_list args;
    va_start(args, fmt);
    vsnprintf(msg + off, LOG_MSG_LEN - off, fmt, args);
    va_end(args);

    pthread_mutex_lock(&g_log_mutex);
    snprintf(g_log_queue[g_log_tail], LOG_MSG_LEN, "%s", msg);
    g_log_tail = (g_log_tail + 1) % LOG_QUEUE_CAP;
    pthread_mutex_unlock(&g_log_mutex);

    sem_post(&g_log_sem);
}

static void *logger_thread(void *arg)
{
    (void)arg;
    FILE *fp = fopen("processamento.log", "w");
    if (!fp) {
        perror("Erro ao abrir processamento.log");
        return NULL;
    }

    fprintf(fp, "# log de processamento\n");
    fprintf(fp, "# formato: [YYYY-MM-DD HH:MM:SS.mmm] [Tn] mensagem\n");

    // log de inicio direto no arquivo (somos o dono dele aqui)
    char ts[64];
    put_log_timestamp(ts, sizeof(ts));
    fprintf(fp, "%s[T3] thread de log iniciada (tid=%lu) - variaveis: "
            "consome g_log_queue, escreve em fp, conta written\n",
            ts, (unsigned long)pthread_self());
    fflush(fp);

    // 'written' conta quantas mensagens ja foram gravadas no arquivo
    long written = 0;

    while (1) {
        sem_wait(&g_log_sem);

        pthread_mutex_lock(&g_log_mutex);
        if (g_log_head == g_log_tail) {
            int active = g_logger_active;
            pthread_mutex_unlock(&g_log_mutex);
            if (!active) break;
            continue;
        }
        char line[LOG_MSG_LEN];
        memcpy(line, g_log_queue[g_log_head], LOG_MSG_LEN);
        g_log_head = (g_log_head + 1) % LOG_QUEUE_CAP;
        pthread_mutex_unlock(&g_log_mutex);

        fprintf(fp, "%s\n", line);
        fflush(fp);

        written++;
        if (written % 20 == 0) {
            put_log_timestamp(ts, sizeof(ts));
            fprintf(fp, "%s[T3] progresso da escrita: written=%ld mensagens drenadas de g_log_queue\n",
                    ts, written);
            fflush(fp);
        }
    }

    // drena qualquer mensagem que tenha sobrado na fila
    pthread_mutex_lock(&g_log_mutex);
    while (g_log_head != g_log_tail) {
        fprintf(fp, "%s\n", g_log_queue[g_log_head]);
        g_log_head = (g_log_head + 1) % LOG_QUEUE_CAP;
        written++;
    }
    pthread_mutex_unlock(&g_log_mutex);

    put_log_timestamp(ts, sizeof(ts));
    fprintf(fp, "%s[T3] thread de log finalizada - written=%ld no total\n",
            ts, written);
    fflush(fp);
    fclose(fp);
    return NULL;
}

static char *read_file(const char *filename)
{
    FILE *fp = fopen(filename, "r");
    if (!fp) return NULL;

    fseek(fp, 0, SEEK_END);
    long size = ftell(fp);
    fseek(fp, 0, SEEK_SET);

    char *buf = malloc((size_t)size + 1);
    if (!buf) {
        fclose(fp);
        return NULL;
    }
    size_t read_bytes = fread(buf, 1, (size_t)size, fp);
    buf[read_bytes] = '\0';
    fclose(fp);
    return buf;
}

// processa o JSON interno (que vem dentro de brute_data ou payload)
static void process_record(const char *json_str)
{
    cJSON *root = cJSON_Parse(json_str);
    if (!root) return;

    cJSON *device_name_obj = cJSON_GetObjectItemCaseSensitive(root, "device_name");
    cJSON *data_arr        = cJSON_GetObjectItemCaseSensitive(root, "data");

    if (!cJSON_IsString(device_name_obj) || !cJSON_IsArray(data_arr)) {
        cJSON_Delete(root);
        return;
    }

    SensorRecord rec;
    memset(&rec, 0, sizeof(rec));

    if (strstr(device_name_obj->valuestring, "Bento"))
        strncpy(rec.city, "Bento Gonçalves", CITY_LEN - 1);
    else
        strncpy(rec.city, "Caxias do Sul", CITY_LEN - 1);

    cJSON *item;
    cJSON_ArrayForEach(item, data_arr) {
        cJSON *var_obj  = cJSON_GetObjectItemCaseSensitive(item, "variable");
        cJSON *val_obj  = cJSON_GetObjectItemCaseSensitive(item, "value");
        cJSON *time_obj = cJSON_GetObjectItemCaseSensitive(item, "time");

        if (!cJSON_IsString(var_obj) || !cJSON_IsString(time_obj))
            continue;

        const char *vname = var_obj->valuestring;
        const char *tstr  = time_obj->valuestring;

        if (strcmp(vname, "temperature") == 0 && cJSON_IsNumber(val_obj)) {
            rec.temperature = val_obj->valuedouble;
            rec.has_temp = 1;
            strncpy(rec.timestamp, tstr, TS_LEN - 1);
        } else if (strcmp(vname, "humidity") == 0 && cJSON_IsNumber(val_obj)) {
            rec.humidity = val_obj->valuedouble;
            rec.has_hum = 1;
        } else if (strcmp(vname, "airpressure") == 0 && cJSON_IsNumber(val_obj)) {
            rec.airpressure = val_obj->valuedouble;
            rec.has_press = 1;
        } else if (strcmp(vname, "batterylevel") == 0 && cJSON_IsNumber(val_obj)) {
            rec.batterylevel = val_obj->valuedouble;
            rec.has_bat = 1;
        } else if (strcmp(vname, "lora_spreading_factor") == 0 && cJSON_IsNumber(val_obj)) {
            rec.spreading_factor = (int)val_obj->valuedouble;
            rec.has_sf = 1;
        }
    }

    // registros sem leitura de temperatura sao ignorados
    if (!rec.has_temp) {
        log_message("[T1] registro IGNORADO: cidade=%s - sem leitura de temperatura",
                    rec.city);
        cJSON_Delete(root);
        return;
    }

    char dedup_key[DEDUP_KEY_LEN];
    snprintf(dedup_key, sizeof(dedup_key), "%s|%s", rec.city, rec.timestamp);

    if (hash_insert(dedup_key)) {
        // empurra na fila para T2 consumir
        sem_wait(&g_record_space_sem); // espera espaco livre (backpressure)
        pthread_mutex_lock(&g_record_mutex);
        g_record_queue[g_record_tail] = rec;
        g_record_tail = (g_record_tail + 1) % RECORD_QUEUE_CAP;
        g_total_records++;
        if (strstr(rec.city, "Bento"))
            g_file_added_bg[g_current_file_idx]++;
        else
            g_file_added_cx[g_current_file_idx]++;
        pthread_mutex_unlock(&g_record_mutex);
        sem_post(&g_record_items_sem); // avisa T2 que tem item novo
    } else {
        g_total_dupes++;
        log_message("[T1] DUPLICATA: cidade=%s timestamp=%s arquivo=%s",
                    rec.city, rec.timestamp,
                    g_filenames[g_current_file_idx]);
    }

    cJSON_Delete(root);
}

static void parse_file(const char *filename, int file_idx, const char *inner_field)
{
    g_current_file_idx = file_idx;

    log_message("[T1] iniciando leitura do arquivo '%s' (campo='%s')",
                filename, inner_field);

    double t0 = now_seconds();

    char *content = read_file(filename);
    if (!content) {
        log_message("[T1] ERRO: nao foi possivel abrir '%s'", filename);
        return;
    }

    size_t fsize = strlen(content);
    double t_read = now_seconds();
    log_message("[T1] arquivo '%s' carregado: %.2f KB em %.3f s",
                filename, fsize / 1024.0, t_read - t0);

    cJSON *root = cJSON_Parse(content);
    free(content);
    if (!root) {
        log_message("[T1] ERRO: cJSON_Parse falhou para '%s'", filename);
        return;
    }

    int before = g_total_records;
    int dupes_before = g_total_dupes;
    int count = cJSON_GetArraySize(root);
    g_file_records[file_idx] = count;

    log_message("[T1] '%s': count=%d registros para ler - iniciando varredura",
                filename, count);

    // 'processed' = registros do arquivo ja lidos
    // 'count'     = total de registros no arquivo
    // marca de progresso a cada 25% da varredura
    int processed = 0;
    int step = count / 4;
    int next_mark = step;

    cJSON *item;
    cJSON_ArrayForEach(item, root) {
        cJSON *inner = cJSON_GetObjectItemCaseSensitive(item, inner_field);
        if (cJSON_IsString(inner) && inner->valuestring)
            process_record(inner->valuestring);

        processed++;
        if (step > 0 && processed >= next_mark) {
            log_message("[T1] lendo '%s': processed=%d de count=%d (%.0f%%) | "
                        "g_total_records=%d, g_total_dupes=%d | "
                        "fila: g_record_tail=%d, g_record_head=%d, ocupacao=%d/%d",
                        filename, processed, count,
                        100.0 * processed / count,
                        g_total_records, g_total_dupes,
                        g_record_tail, g_record_head,
                        (g_record_tail - g_record_head + RECORD_QUEUE_CAP) % RECORD_QUEUE_CAP,
                        RECORD_QUEUE_CAP);
            next_mark += step;
        }
    }

    cJSON_Delete(root);

    double t_parse = now_seconds();
    int added = g_total_records - before;
    int dupes = g_total_dupes - dupes_before;
    double rate = (t_parse - t_read) > 0 ? count / (t_parse - t_read) : 0;

    log_message("[T1] parsing de '%s' concluido em %.3f s (%.0f reg/s)",
                filename, t_parse - t_read, rate);
    log_message("[T1] '%s': %d lidos, %d adicionados (Caxias=%d, Bento=%d), %d duplicatas",
                filename, count, added,
                g_file_added_cx[file_idx], g_file_added_bg[file_idx], dupes);
}

static void *reader_thread(void *arg)
{
    (void)arg;
    double t0 = now_seconds();
    log_message("[T1] thread de LEITURA iniciada (tid=%lu) - variaveis: "
                "produz em g_record_queue, deduplica via g_dedup_table, "
                "conta g_total_records/g_total_dupes",
                (unsigned long)pthread_self());
    log_message("[T1] fila g_record_queue: buffer circular FIFO, capacidade=%d - "
                "T1 escreve em g_record_tail, T2 consome de g_record_head",
                RECORD_QUEUE_CAP);

    parse_file(g_filenames[0], 0, "brute_data");
    parse_file(g_filenames[1], 1, "payload");

    int total_cx = g_file_added_cx[0] + g_file_added_cx[1];
    int total_bg = g_file_added_bg[0] + g_file_added_bg[1];
    int total_lidos = g_file_records[0] + g_file_records[1];
    double dup_rate = total_lidos > 0 ? 100.0 * g_total_dupes / total_lidos : 0;

    log_message("[T1] LEITURA finalizada em %.3f s", now_seconds() - t0);
    log_message("[T1] totais: %d unicos | Caxias=%d, Bento=%d | %d duplicatas (%.2f%%)",
                g_total_records, total_cx, total_bg, g_total_dupes, dup_rate);
    log_message("[T1] sinalizando fim da producao para a thread de calculo");

    // marca fim e destrava T2 caso esteja dormindo no sem_wait
    pthread_mutex_lock(&g_record_mutex);
    g_reader_done = 1;
    pthread_mutex_unlock(&g_record_mutex);
    sem_post(&g_record_items_sem);
    return NULL;
}

static int city_index(const char *city)
{
    return strstr(city, "Bento") ? 1 : 0;
}

static void init_stats(void)
{
    const char *names[2] = { "Caxias do Sul", "Bento Gonçalves" };
    for (int i = 0; i < 2; i++) {
        memset(&g_stats[i], 0, sizeof(CityStats));
        g_stats[i].min_temp  = DBL_MAX;
        g_stats[i].max_temp  = -DBL_MAX;
        g_stats[i].min_hum   = DBL_MAX;
        g_stats[i].max_hum   = -DBL_MAX;
        g_stats[i].min_press = DBL_MAX;
        g_stats[i].max_press = -DBL_MAX;
        strncpy(g_stats[i].city_name, names[i], CITY_LEN - 1);
    }
}

static void update_stats_with_record(const SensorRecord *r)
{
    CityStats *s = &g_stats[city_index(r->city)];

    s->total_records++;

    if (r->timestamp[0] != '\0') {
        if (s->first_date[0] == '\0' || strcmp(r->timestamp, s->first_date) < 0)
            strncpy(s->first_date, r->timestamp, TS_LEN - 1);
        if (s->last_date[0] == '\0' || strcmp(r->timestamp, s->last_date) > 0)
            strncpy(s->last_date, r->timestamp, TS_LEN - 1);
    }

    if (r->has_temp) {
        s->sum_temp += r->temperature;
        s->count_temp++;
        if (r->temperature < s->min_temp) {
            s->min_temp = r->temperature;
            strncpy(s->min_temp_time, r->timestamp, TS_LEN - 1);
        }
        if (r->temperature > s->max_temp) {
            s->max_temp = r->temperature;
            strncpy(s->max_temp_time, r->timestamp, TS_LEN - 1);
        }
    }

    if (r->has_hum) {
        s->sum_hum += r->humidity;
        s->count_hum++;
        if (r->humidity < s->min_hum) {
            s->min_hum = r->humidity;
            strncpy(s->min_hum_time, r->timestamp, TS_LEN - 1);
        }
        if (r->humidity > s->max_hum) {
            s->max_hum = r->humidity;
            strncpy(s->max_hum_time, r->timestamp, TS_LEN - 1);
        }
    }

    if (r->has_press) {
        s->sum_press += r->airpressure;
        s->count_press++;
        if (r->airpressure < s->min_press) {
            s->min_press = r->airpressure;
            strncpy(s->min_press_time, r->timestamp, TS_LEN - 1);
        }
        if (r->airpressure > s->max_press) {
            s->max_press = r->airpressure;
            strncpy(s->max_press_time, r->timestamp, TS_LEN - 1);
        }
    }

    // bateria: pega a primeira e a ultima leitura no tempo
    if (r->has_bat && r->timestamp[0] != '\0') {
        if (s->first_bat_time[0] == '\0' || strcmp(r->timestamp, s->first_bat_time) < 0) {
            s->first_bat = r->batterylevel;
            strncpy(s->first_bat_time, r->timestamp, TS_LEN - 1);
        }
        if (s->last_bat_time[0] == '\0' || strcmp(r->timestamp, s->last_bat_time) > 0) {
            s->last_bat = r->batterylevel;
            strncpy(s->last_bat_time, r->timestamp, TS_LEN - 1);
        }
    }

    if (r->has_sf && r->spreading_factor >= 7 && r->spreading_factor <= 12)
        s->sf_used[r->spreading_factor] = 1;
}

static void *calculator_thread(void *arg)
{
    (void)arg;

    log_message("[T2] thread de CALCULO iniciada (tid=%lu) - variaveis: "
                "consome g_record_queue, agrega em g_stats[], conta consumed",
                (unsigned long)pthread_self());

    double t0 = now_seconds();
    init_stats();

    int consumed = 0;
    while (1) {
        sem_wait(&g_record_items_sem);

        pthread_mutex_lock(&g_record_mutex);
        if (g_record_head == g_record_tail) {
            // fila vazia: so chega aqui se T1 sinalizou fim
            int done = g_reader_done;
            pthread_mutex_unlock(&g_record_mutex);
            if (done) break;
            continue;
        }
        SensorRecord rec = g_record_queue[g_record_head];
        g_record_head = (g_record_head + 1) % RECORD_QUEUE_CAP;
        pthread_mutex_unlock(&g_record_mutex);

        sem_post(&g_record_space_sem); // libera espaco pro produtor

        update_stats_with_record(&rec);
        consumed++;

        // progresso da agregacao a cada 10000 registros tirados da fila
        // 'consumed' = registros ja consumidos e agregados ate aqui
        if (consumed % 10000 == 0) {
            double avg_parc0 = g_stats[0].count_temp > 0
                             ? g_stats[0].sum_temp / g_stats[0].count_temp : 0;
            double avg_parc1 = g_stats[1].count_temp > 0
                             ? g_stats[1].sum_temp / g_stats[1].count_temp : 0;
            log_message("[T2] agregando: consumed=%d | "
                        "g_stats[0] (%s) count_temp=%d sum_temp=%.1f media_parcial=%.2f, "
                        "g_stats[1] (%s) count_temp=%d sum_temp=%.1f media_parcial=%.2f | "
                        "fila: g_record_head=%d, g_record_tail=%d, ocupacao=%d/%d",
                        consumed,
                        g_stats[0].city_name, g_stats[0].count_temp,
                        g_stats[0].sum_temp, avg_parc0,
                        g_stats[1].city_name, g_stats[1].count_temp,
                        g_stats[1].sum_temp, avg_parc1,
                        g_record_head, g_record_tail,
                        (g_record_tail - g_record_head + RECORD_QUEUE_CAP) % RECORD_QUEUE_CAP,
                        RECORD_QUEUE_CAP);
        }
    }

    double t_agg = now_seconds();
    log_message("[T2] agregacao concluida em %.3f s (%d registros consumidos)",
                t_agg - t0, consumed);

    for (int i = 0; i < 2; i++) {
        CityStats *s = &g_stats[i];
        double avg_t = s->count_temp  > 0 ? s->sum_temp  / s->count_temp  : 0;
        double avg_h = s->count_hum   > 0 ? s->sum_hum   / s->count_hum   : 0;
        double avg_p = s->count_press > 0 ? s->sum_press / s->count_press : 0;

        log_message("[T2] === %s (%d registros) ===", s->city_name, s->total_records);
        log_message("[T2]   periodo: %s -> %s", s->first_date, s->last_date);
        log_message("[T2]   temperatura: min=%.2f max=%.2f media=%.2f "
                    "(sum_temp=%.2f / count_temp=%d)",
                    s->min_temp, s->max_temp, avg_t, s->sum_temp, s->count_temp);
        log_message("[T2]   umidade:     min=%.2f max=%.2f media=%.2f "
                    "(sum_hum=%.2f / count_hum=%d)",
                    s->min_hum, s->max_hum, avg_h, s->sum_hum, s->count_hum);
        log_message("[T2]   pressao:     min=%.2f max=%.2f media=%.2f "
                    "(sum_press=%.2f / count_press=%d)",
                    s->min_press, s->max_press, avg_p, s->sum_press, s->count_press);
        log_message("[T2]   bateria:     inicial=%.2fV final=%.2fV consumo=%.2fV",
                    s->first_bat, s->last_bat, s->first_bat - s->last_bat);

        char sf_buf[64] = "";
        int off = 0;
        for (int sf = 7; sf <= 12; sf++) {
            if (s->sf_used[sf])
                off += snprintf(sf_buf + off, sizeof(sf_buf) - off,
                                "%sSF%d", off ? "," : "", sf);
        }
        log_message("[T2]   spreading factors: %s", off ? sf_buf : "nenhum");
    }

    log_message("[T2] CALCULO finalizado em %.3f s", now_seconds() - t0);
    return NULL;
}

// "2025-11-04T19:42:43.651Z" -> "04/11/2025 19:42:43"
static void format_timestamp(const char *iso, char *out, size_t out_size)
{
    int year, month, day, hour, min, sec;
    if (sscanf(iso, "%d-%d-%dT%d:%d:%d", &year, &month, &day, &hour, &min, &sec) == 6) {
        snprintf(out, out_size, "%02d/%02d/%04d %02d:%02d:%02d",
                 day, month, year, hour, min, sec);
    } else {
        strncpy(out, iso, out_size - 1);
        out[out_size - 1] = '\0';
    }
}

static void format_date(const char *iso, char *out, size_t out_size)
{
    int year, month, day;
    if (sscanf(iso, "%d-%d-%d", &year, &month, &day) == 3) {
        snprintf(out, out_size, "%02d/%02d/%04d", day, month, year);
    } else {
        strncpy(out, iso, out_size - 1);
        out[out_size - 1] = '\0';
    }
}

// 43191 -> "43.191"
static void format_number(int n, char *out, size_t out_size)
{
    char raw[32];
    snprintf(raw, sizeof(raw), "%d", n);
    int len = (int)strlen(raw);

    size_t j = 0;
    for (int i = 0; i < len && j + 1 < out_size; i++) {
        out[j++] = raw[i];
        int rem = len - i - 1;
        if (rem > 0 && rem % 3 == 0 && j + 1 < out_size)
            out[j++] = '.';
    }
    out[j] = '\0';
}

static void print_results(double elapsed)
{
    char num_buf[32];
    char d1[32], d2[32];

    printf("\n");
    printf("============================================================\n");
    printf("ANÁLISE DE DADOS DOS SENSORES - CityLivingLab\n");
    printf("Processamento utilizando pthreads\n");
    printf("============================================================\n\n");

    for (int f = 0; f < 2; f++) {
        format_number(g_file_records[f], num_buf, sizeof(num_buf));
        printf("Arquivo analisado: %s\n", g_filenames[f]);
        printf("Total de registros lidos: %s\n\n", num_buf);
    }

    for (int i = 0; i < 2; i++) {
        CityStats *s = &g_stats[i];
        format_number(s->total_records, num_buf, sizeof(num_buf));
        format_date(s->first_date, d1, sizeof(d1));
        format_date(s->last_date, d2, sizeof(d2));
        printf("Cidade: %s\n", s->city_name);
        printf("Total de registros processados: %s\n", num_buf);
        printf("Período analisado: %s a %s\n\n", d1, d2);
    }

    printf("------------------------------------------------------------\n");
    printf("TEMPERATURA (°C)\n");
    printf("------------------------------------------------------------\n");
    printf("%-18s| %-7s| %-22s| %-7s| %-22s| Média\n",
           "Cidade", "Mínima", "Data/Hora", "Máxima", "Data/Hora");
    printf("-----------------------------------------------------------------------------------------------\n");
    for (int i = 0; i < 2; i++) {
        CityStats *s = &g_stats[i];
        char tmin[32], tmax[32];
        format_timestamp(s->min_temp_time, tmin, sizeof(tmin));
        format_timestamp(s->max_temp_time, tmax, sizeof(tmax));
        double avg = s->count_temp > 0 ? s->sum_temp / s->count_temp : 0;
        printf("%-18s| %-7.2f| %-22s| %-7.2f| %-22s| %.2f\n",
               s->city_name, s->min_temp, tmin, s->max_temp, tmax, avg);
    }

    printf("\n\n------------------------------------------------------------\n");
    printf("UMIDADE (%%)\n");
    printf("------------------------------------------------------------\n");
    printf("%-18s| %-7s| %-22s| %-7s| %-22s| Média\n",
           "Cidade", "Mínima", "Data/Hora", "Máxima", "Data/Hora");
    printf("-----------------------------------------------------------------------------------------------\n");
    for (int i = 0; i < 2; i++) {
        CityStats *s = &g_stats[i];
        char tmin[32], tmax[32];
        format_timestamp(s->min_hum_time, tmin, sizeof(tmin));
        format_timestamp(s->max_hum_time, tmax, sizeof(tmax));
        double avg = s->count_hum > 0 ? s->sum_hum / s->count_hum : 0;
        printf("%-18s| %-7.2f| %-22s| %-7.2f| %-22s| %.2f\n",
               s->city_name, s->min_hum, tmin, s->max_hum, tmax, avg);
    }

    printf("\n\n------------------------------------------------------------\n");
    printf("PRESSÃO ATMOSFÉRICA (hPa)\n");
    printf("------------------------------------------------------------\n");
    printf("%-18s| %-7s| %-22s| %-7s| %-22s| Média\n",
           "Cidade", "Mínima", "Data/Hora", "Máxima", "Data/Hora");
    printf("-----------------------------------------------------------------------------------------------\n");
    for (int i = 0; i < 2; i++) {
        CityStats *s = &g_stats[i];
        char tmin[32], tmax[32];
        format_timestamp(s->min_press_time, tmin, sizeof(tmin));
        format_timestamp(s->max_press_time, tmax, sizeof(tmax));
        double avg = s->count_press > 0 ? s->sum_press / s->count_press : 0;
        printf("%-18s| %-7.2f| %-22s| %-7.2f| %-22s| %.2f\n",
               s->city_name, s->min_press, tmin, s->max_press, tmax, avg);
    }

    printf("\n\n------------------------------------------------------------\n");
    printf("BATERIA\n");
    printf("------------------------------------------------------------\n");
    printf("%-18s| %-12s| %-10s| Consumo (V)\n", "Cidade", "Inicial (V)", "Final (V)");
    printf("------------------------------------------------------------\n");
    for (int i = 0; i < 2; i++) {
        CityStats *s = &g_stats[i];
        double consumo = s->first_bat - s->last_bat;
        printf("%-18s| %-12.2f| %-10.2f| %.2f\n",
               s->city_name, s->first_bat, s->last_bat, consumo);
    }

    printf("\n\n------------------------------------------------------------\n");
    printf("SPREADING FACTORS UTILIZADOS\n");
    printf("------------------------------------------------------------\n");
    printf("%-18s| SF utilizados\n", "Cidade");
    printf("------------------------------------------------------------\n");
    for (int i = 0; i < 2; i++) {
        CityStats *s = &g_stats[i];
        printf("%-18s| ", s->city_name);
        int first = 1;
        int found = 0;
        for (int sf = 7; sf <= 12; sf++) {
            if (s->sf_used[sf]) {
                if (!first) printf(", ");
                printf("SF%d", sf);
                first = 0;
                found = 1;
            }
        }
        if (!found) printf("Nenhum");
        printf("\n");
    }

    printf("\n\n------------------------------------------------------------\n");
    printf("DESEMPENHO\n");
    printf("------------------------------------------------------------\n");
    printf("Tempo total de execução: %.2f segundos\n", elapsed);
    printf("Threads utilizadas: 3\n");
    printf(" - Thread 1: leitura dos dados e eliminação de duplicatas\n");
    printf(" - Thread 2: cálculo das estatísticas\n");
    printf(" - Thread 3: registro de logs\n");
    printf("\nArquivo de log gerado: processamento.log\n");

    printf("\n============================================================\n");
    printf("Processamento finalizado com sucesso.\n");
    printf("============================================================\n");
}

int main(void)
{
    struct timespec start, end;
    clock_gettime(CLOCK_MONOTONIC, &start);

    sem_init(&g_log_sem, 0, 0);
    sem_init(&g_record_items_sem, 0, 0);
    sem_init(&g_record_space_sem, 0, RECORD_QUEUE_CAP); // fila comeca vazia

    pthread_t t_reader, t_calc, t_logger;

    pthread_create(&t_logger, NULL, logger_thread, NULL);
    log_message("[MAIN] === programa iniciado === (pid=%d)", (int)getpid());
    log_message("[MAIN] sincronizacao: 2 filas (logs e records) + mutex + semaforos");

    pthread_create(&t_reader, NULL, reader_thread, NULL);
    pthread_create(&t_calc,   NULL, calculator_thread, NULL);
    log_message("[MAIN] threads T1 (leitura/produtor) e T2 (calculo/consumidor) criadas");

    pthread_join(t_reader, NULL);
    log_message("[MAIN] T1 (leitura) finalizada com join");
    pthread_join(t_calc, NULL);
    log_message("[MAIN] T2 (calculo) finalizada com join");

    log_message("[MAIN] === programa finalizado, encerrando logger ===");
    g_logger_active = 0;
    sem_post(&g_log_sem);
    pthread_join(t_logger, NULL);

    clock_gettime(CLOCK_MONOTONIC, &end);
    double elapsed = (double)(end.tv_sec - start.tv_sec)
                   + (double)(end.tv_nsec - start.tv_nsec) / 1e9;

    print_results(elapsed);

    sem_destroy(&g_log_sem);
    sem_destroy(&g_record_items_sem);
    sem_destroy(&g_record_space_sem);
    hash_free();

    return 0;
}
