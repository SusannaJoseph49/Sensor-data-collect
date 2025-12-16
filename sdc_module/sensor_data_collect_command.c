#include "sensor_data_collect/sensor_data_collect_command.h"

#include <apps/shell/tash.h>
#include <stdlib.h>
#include <string.h>

#include "pd_log.h"
#include "sensor_data_collect/sensor_data_collect_public.h"
#include "sensor_data_collect/sensor_data_collect_parser.h"

static int sdc_command_handler(sdc_config_s *config) {
    // initialize signal
    PD_LOG_INFO_MSG("[APP] Let's run a proximity detection app\n");

    if (config == NULL) {
        PD_LOG_ERROR_MSG("[APP] invalid arguments\n");
        return -1;
    }

    sdc_set_target_info(config);
    return 0;
}

int command_sdc_sample(int argc, char *argv[]) {
    PD_LOG_INFO_MSG("command nearby sensing sample %d\n", argc);

    if (argc >= 2) {
        if (strcmp(argv[1], "test") == 0) {
            // undo / not supported
            printf("not supported command\n");
        } else if (strcmp(argv[1], "set") == 0) {
            sdc_config_s config;

            if (strcmp(argv[2], "softap") == 0) {
                config.softap = 1;
                config.ssid = argv[3];
                config.pwd = argv[4];
            } else if (strcmp(argv[2], "sta") == 0) {
                config.softap = 0;
                config.ssid = argv[3];
                config.pwd = argv[4];
                config.ip_addr = argv[5];
                config.dump = atoi(argv[6]);
            }

            sdc_command_handler(&config);
        }
    } else {
        sdc_command_handler(NULL);
    }

    return 0;
}

#define BUFSIZE 196968
static uint8_t e_buf[BUFSIZE] = {0};

static void _run_sdc_test(int tcp) {
    sdc_init_config_s config;
    config.proto = tcp; // tcp=1, udp=0

    int res = sdc_init_config(&config);
    if (res != 0) {
        printf("init sdc fail %d\n", res);
        return;
    }

    for (int i = 0; i < 50; i++) {
        printf("send data %d\n", i);
        sdc_post_buf(SDC_BINARY, e_buf, BUFSIZE, 1);
    }

    return;
}

int command_sdc_test_mode(int argc, char *argv[]) {
    PD_LOG_INFO_MSG("command test mode %d\n", argc);

    if (argc != 2) {
        printf("invalid arguments\n");
        return -1;
    }

    if (strncmp("tcp", argv[1], strlen("tcp") + 1) == 0) {
        printf("run tcp sample\n");
        _run_sdc_test(1);
        return 0;

    } else if (strncmp("udp", argv[1], strlen("udp") + 1) == 0) {
        printf("run udp sample\n");
        _run_sdc_test(0);
        return 0;
    }

    printf("invalid argument %s\n", argv[1]);
    return 0;
}
