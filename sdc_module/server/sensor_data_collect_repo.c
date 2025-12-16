#include "sensor_data_collect_repo.h"
#include <dirent.h>
#include <netinet/in.h>
#include <sensor_data_collect/sensor_data_collect_public.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdint.h>
#include <stdio.h>

#define SDC_LOG_ERR(...) printf(__VA_ARGS__)
#define SDC_LOG_INFO(...)

static int32_t g_file_fetch_idx = 0;
static int32_t g_file_count = -1;
static char **g_files = NULL;
static sdc_data_handler g_data_handler = NULL;
static sdc_repo_config_s g_config = {NULL, NULL, 0};
static int compare(const void *a, const void *b) {
    return strcmp(*(const char **)a, *(const char **)b);
}

static int32_t _get_file_size(FILE *file) {
    fseek(file, 0, SEEK_END);
    int32_t size = ftell(file);
    fseek(file, 0, SEEK_SET);
    return size;
}

static int _handle_file(char *filepath, uint8_t **out_buf,
                        int32_t *out_buf_size) {
    FILE *file = fopen(filepath, "r");
    if (!file) {
        perror("fopen fail\n");
        return -1;
    }

    uint32_t size = _get_file_size(file);

    uint8_t *buf = malloc(size);
    if (!buf) {
        perror("malloc failed");
        fclose(file);
        return -1;
    }

    if (fread(buf, 1, size, file) != size) {
        perror("fread failed");
        free(buf);
        fclose(file);
        return -1;
    }

    char magic_word[4];
    int32_t num_items = 0;
    memcpy(magic_word, buf, sizeof(magic_word));
    memcpy(&num_items, &buf[4], sizeof(int32_t));
    num_items = ntohl(num_items);

    SDC_LOG_INFO("\nReading file: %s size %d\n", filepath, size);
    SDC_LOG_INFO("buf %c %c %c %c items %d\n",
                 magic_word[0], magic_word[1],
                 magic_word[2], magic_word[3], num_items);

    int32_t offset = 8;
    for (int i = 0; i < num_items; i++) {
        int32_t key;
        int32_t data_size;

        memcpy(&key, buf + offset, sizeof(int32_t));
        key = ntohl(key);

        memcpy(&data_size, buf + offset + 4, sizeof(int32_t));
        data_size = ntohl(data_size);

        SDC_LOG_INFO("key %d data size %d\n", key, data_size);

        if (key == SDC_BINARY) {
            // callback
            if (g_data_handler) g_data_handler(buf + offset + 8, data_size);
            printf("debug %p\n", buf + offset + 8);
            *out_buf = buf + offset + 8;
            *out_buf_size = data_size;
            break;
        }

        offset += (8 + data_size);
    }

    fclose(file);
    return 0;
}

static int _fetch_files(void) {
    DIR *dir = opendir((const char *)g_config.file_path);
    if (!dir) {
        perror("opendir failed\n");
        return -1;
    }

    // get the number of files
    int32_t count = 0;
    struct dirent *entry;
    while ((entry = readdir(dir))) {
        if (entry->d_type == DT_REG) {
            count++;
        }
    }

    rewinddir(dir);

    g_file_count = count;
    SDC_LOG_INFO("total files count: %d\n", g_file_count);

    // alloc files array
    g_files = malloc(count * sizeof(char *));
    if (!g_files) {
        perror("malloc failed\n");
        closedir(dir);
        return -1;
    }

    // get file name
    uint32_t idx = 0;
    while ((entry = readdir(dir))) {
        if (entry->d_type == DT_REG) {
            g_files[idx++] = strdup(entry->d_name);
        }
    }

    closedir(dir);

    // file sort
    qsort(g_files, count, sizeof(char *), compare);

    return 0;
}

int sdc_init_repo(sdc_repo_config_s *config) {
    g_config.file_path = (uint8_t *)strdup((const char *)config->file_path);
    g_config.evt_handler = config->evt_handler;
    g_config.interval = config->interval;

    return _fetch_files();
}

// should free buf
int sdc_fetch_next_data(uint8_t **buf, int32_t *buf_size) {
    g_data_handler = NULL;
    char filepath[1024];

    if (g_file_fetch_idx >= g_file_count) return -1;

    snprintf(filepath, sizeof(filepath), "%s/%s",
             g_config.file_path,
             g_files[g_file_fetch_idx++]);

    printf("pkbuild handle file: %s\n", filepath);

    _handle_file(filepath, buf, buf_size);

    return 0;
}

int sdc_subscribe_data(sdc_data_handler cbk) {
    g_data_handler = cbk;
    char filepath[1024];
    uint8_t *buf = NULL;
    int32_t buf_size;

    for (int i = 0; i < g_file_count; i++) {
        snprintf(filepath, sizeof(filepath), "%s/%s",
                 g_config.file_path,
                 g_files[i]);

        _handle_file(filepath, &buf, &buf_size);
        free(buf);
        usleep(g_config.interval * 1000);
    }

    if (g_config.evt_handler) g_config.evt_handler(SDC_EVT_FETCH_DONE);
    for (int i = 0; i < g_file_count; i++)free(g_files[i]);
    free(g_files);

    return 0;
}
