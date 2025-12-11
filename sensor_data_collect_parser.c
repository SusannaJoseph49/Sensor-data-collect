#include "sensor_data_collect/sensor_data_collect_parser.h"

#ifndef __TIZENRT_UNITTEST__
#define INFO_FILE_PATH "/mnt/ip_info2"
#else
#define INFO_FILE_PATH "ip_info2.txt"
#endif

#define MAX_LINE_LENGTH 128
#define SERVER_ADDR ""        // address to the PC
#define SERVER_PORT 8080      // udp port of PC
#define SSID ""
#define PSWD ""
#define DUMP 0

static int find_char(const char *str, char ch, int loc) {
    int pos = -1;
    int len = strlen(str);
    int sloc = 1;

    for (int i = 0; i < len; i++) {
        if (str[i] == ch) {
            if (sloc == loc) {
                pos = i;
                break;
            }
            sloc++;
        }
    }

    return pos;
}

static void _remove_config_file(void) {
    FILE *file = fopen(INFO_FILE_PATH, "r");
    if (file) {
        fclose(file);
        if (remove(INFO_FILE_PATH) == 0) {
            printf("config file is removed\n");
        } else {
            printf("error deleting fail\n");
        }
    }
}

void sdc_set_target_info(sdc_config_s *config) {
    // Format:
    // IP_addr;SSID;PWD;DUMP;SoftAP

    if (!config) {
        _remove_config_file();
        return;
    }

    FILE *file = fopen(INFO_FILE_PATH, "w");
    if (!file) {
        PD_LOG_ERROR_MSG("Failed to open the file.\n");
        return;
    }

    if (config->softap == 1) {
        PD_LOG_INFO_MSG("set SoftAP info to the file(%s) ip(%s) ssid(%s)\n",
                        INFO_FILE_PATH, config->ip_addr, config->ssid);

        // format: 1;ssid;pwd;
        fprintf(file, "1;%s;%s;\n", config->ssid, config->pwd);

    } else {
        PD_LOG_INFO_MSG("set STA info to the file(%s) ip(%s) ssid(%s)\n",
                        INFO_FILE_PATH, config->ip_addr, config->ssid);

        // format:
        // 0;ssid;pwd;ip_addr;dump;
        fprintf(file, "0;%s;%s;%s;%d\n",
                config->ssid, config->pwd, config->ip_addr, config->dump);
    }

    // Close the file
    fclose(file);
}

int sdc_get_target_info(sdc_config_s *config) {
    PD_LOG_INFO_MSG("try open ip info file\n");

    FILE *file = fopen(INFO_FILE_PATH, "r");
    if (file == NULL) {
        PD_LOG_ERROR_MSG("Failed to open the file.\n");
        strncpy(config->ssid, SSID, 64);
        strncpy(config->ip_addr, SERVER_ADDR, 32);
        strncpy(config->pwd, PSWD, 64);
        config->dump = 0;
        return -1;
    }

    char line[MAX_LINE_LENGTH];
    memset(line, 0, MAX_LINE_LENGTH);

    if (fgets(line, sizeof(line), file) != NULL) {
        if (line[0] == '0') {
            // STA config
            // 0;ssid;pwd;ip_addr;dump;
            config->softap = 0;

            int ssid_idx = find_char(line, ';', 1);
            int pwd_idx = find_char(line, ';', 2);
            int ip_idx  = find_char(line, ';', 3);
            int dump_idx = find_char(line, ';', 4);

            strncpy(config->ssid, &line[ssid_idx + 1], pwd_idx - ssid_idx - 1);
            strncpy(config->pwd, &line[pwd_idx + 1], ip_idx - pwd_idx - 1);
            strncpy(config->ip_addr, &line[ip_idx + 1], dump_idx - ip_idx - 1);

            config->dump = line[dump_idx + 1] - '0';

        } else {
            // SoftAP config
            config->softap = 1;

            int ssid_idx = find_char(line, ';', 1);
            int pwd_idx  = find_char(line, ';', 2);
            int end_idx  = find_char(line, ';', 3);

            strncpy(config->ssid, &line[ssid_idx + 1], pwd_idx - ssid_idx - 1);
            strncpy(config->pwd, &line[pwd_idx + 1], end_idx - pwd_idx - 1);
        }
    }

    // Close file
    fclose(file);
    return 0;
}
