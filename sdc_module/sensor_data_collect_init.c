#include "sensor_data_collect_common.h"

static int _sdc_init(sdc_init_config_s *config);
static int _sdc_set_ip(char *ipaddr);
static int _set_dump(int enable);
static int _handle_softap_command(void);
static int _handle_sta_command(void);
static int _alloc_config(sdc_config_s *config);
static void _free_config(sdc_config_s *config);
static int _set_conn_handler(sdc_init_config_s *config);

static int _create_tcp_sock(sdc_conn_handler_s *hnd);
static int _send_data_tcp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len);
static int _recv_data_tcp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len);
static int _create_tcp_server_sock(sdc_conn_handler_s *hnd);
static int _create_udp_sock(sdc_conn_handler_s *hnd);
static int _close_sock(sdc_conn_handler_s *hnd);
static int _send_data_udp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t size);
static int _recv_data_udp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len);
int sdc_prepare_tcp_server_socket(void);

sdc_state_e g_sdc_state = SDC_UNINITIALIZED;
const uint32_t g_magic_word = 0x70736667;
sdc_config_s g_sconfig;
char g_ip_addr[32] = { 0 };
int g_conn_proto = 0;

sdc_conn_handler_s g_conn_handler = {
    NULL,
    NULL,
    NULL,
    NULL,
    -1,
    { 0 },
};

static int _create_tcp_sock(sdc_conn_handler_s *hnd) {
    hnd->sock = socket(AF_INET, SOCK_STREAM, 0);
    if (hnd->sock < 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: failed to fetch a socket fd: %s\n",
                         strerror(errno));
        return -1;
    }

    memset(&hnd->serv_addr, 0, sizeof(hnd->serv_addr));
    hnd->serv_addr.sin_family = AF_INET;
    hnd->serv_addr.sin_addr.s_addr = inet_addr(g_ip_addr);

    if (hnd->serv_addr.sin_addr.s_addr == INADDR_NONE) {
        PD_LOG_ERROR_MSG("[SDC] TCP: Invalid IP address: %s\n", g_ip_addr);
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    hnd->serv_addr.sin_port = htons(SERVER_PORT);

    if (connect(hnd->sock,
                (struct sockaddr *)&hnd->serv_addr,
                sizeof(hnd->serv_addr)) < 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: failed to connect to %s:%d: %s\n",
                         g_ip_addr, SERVER_PORT, strerror(errno));
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    PD_LOG_INFO_MSG("[SDC] TCP: Connected to %s:%d\n", g_ip_addr, SERVER_PORT);
    return 0;
}

static int _send_data_tcp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len) {
    if (hnd->sock == -1) {
        PD_LOG_ERROR_MSG("[SDC] TCP: Socket not initialized for sending.\n");
        return -1;
    }

    fd_set wfds;
    struct timeval timeout;
    FD_ZERO(&wfds);
    FD_SET(hnd->sock, &wfds);

    timeout.tv_sec = 5;
    timeout.tv_usec = 0;

    int ret = select(hnd->sock + 1, NULL, &wfds, NULL, &timeout);
    if (ret < 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: select error: %s\n", strerror(errno));
        return -1;
    } else if (ret == 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: select timeout\n");
        return -1;
    }

    if (FD_ISSET(hnd->sock, &wfds)) {
        int bytes_sent = send(hnd->sock, buf, len, 0);

        if (bytes_sent < 0) {
            PD_LOG_ERROR_MSG("[SDC] TCP: send data failed: %s\n", strerror(errno));
            return -1;
        } else if (bytes_sent == 0) {
            PD_LOG_DEBUG_MSG("[SDC] TCP: server disconnected\n");
            return -1;
        }

        SDC_LOG_INFO("[SDC] TCP sent %d bytes\n", bytes_sent);
    }

    return 0;
}

static int _recv_data_tcp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len) {
    if (!hnd || hnd->sock == -1 || !buf || len <= 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: invalid arguments to recv.\n");
        return -1;
    }

    int bytes = recv(hnd->sock, buf, len, 0);
    if (bytes < 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: recv failed: %s\n", strerror(errno));
    }

    return bytes;
}

static int _create_tcp_server_sock(sdc_conn_handler_s *hnd) {
    if (hnd->sock != -1) {
        close(hnd->sock);
        hnd->sock = -1;
    }
    hnd->sock = socket(AF_INET, SOCK_STREAM, 0);
    if (hnd->sock < 0) {
        PD_LOG_ERROR_MSG(
            "[SDC] TCP Server: failed to fetch a socket fd: %s\n",
            strerror(errno));
        return -1;
    }

    int opt = 1;
    if (setsockopt(hnd->sock, SOL_SOCKET, SO_REUSEADDR,
                   &opt, sizeof(opt)) < 0) {
        PD_LOG_ERROR_MSG(
            "[SDC] TCP Server: failed to set SO_REUSEADDR: %s\n",
            strerror(errno));
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    memset(&hnd->serv_addr, 0, sizeof(hnd->serv_addr));
    hnd->serv_addr.sin_family = AF_INET;
    hnd->serv_addr.sin_addr.s_addr = INADDR_ANY;
    hnd->serv_addr.sin_port = htons(SERVER_PORT);

    if (bind(hnd->sock,
             (struct sockaddr *)&hnd->serv_addr,
             sizeof(hnd->serv_addr)) < 0) {
        PD_LOG_ERROR_MSG(
            "[SDC] TCP Server: failed to bind to port %d: %s\n",
            SERVER_PORT, strerror(errno));
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    if (listen(hnd->sock, 5) < 0) {
        PD_LOG_ERROR_MSG(
            "[SDC] TCP Server: failed to listen on port %d: %s\n",
            SERVER_PORT, strerror(errno));
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    PD_LOG_INFO_MSG("[SDC] TCP Server: Listening on port %d\n", SERVER_PORT);
    return 0;
}

int sdc_prepare_tcp_server_socket(void) {
    return _create_tcp_server_sock(&g_conn_handler);
}

static int _create_udp_sock(sdc_conn_handler_s *hnd) {
    if ((hnd->sock = socket(AF_INET, SOCK_DGRAM, 0)) < 0) {
        PD_LOG_ERROR_MSG("[SDC] UDP: failed to fetch a socket fd: %s\n",
                         strerror(errno));
        return -1;
    }

    memset(&hnd->serv_addr, 0, sizeof(hnd->serv_addr));
    hnd->serv_addr.sin_family = AF_INET;
    hnd->serv_addr.sin_addr.s_addr = inet_addr(g_ip_addr);

    if (hnd->serv_addr.sin_addr.s_addr == INADDR_NONE) {
        PD_LOG_ERROR_MSG("[SDC] UDP: Invalid IP address: %s\n", g_ip_addr);
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    hnd->serv_addr.sin_port = htons(SERVER_PORT);

    PD_LOG_INFO_MSG("[SDC] UDP: Socket created for %s:%d\n",
                    g_ip_addr, SERVER_PORT);

    return 0;
}

static int _close_sock(sdc_conn_handler_s *hnd) {
    if (hnd->sock != -1) {
        if (close(hnd->sock) < 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to close socket fd %d: %s\n",
                             hnd->sock, strerror(errno));
        } else {
            PD_LOG_INFO_MSG("[SDC] Socket fd %d closed.\n", hnd->sock);
        }
        hnd->sock = -1;
    }
    return 0;
}

static int _send_data_udp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t size) {
    if (hnd->sock == -1) {
        PD_LOG_ERROR_MSG("[SDC] UDP: Socket not initialized for sending.\n");
        return -1;
    }

    ssize_t sent_bytes =
        sendto(hnd->sock, (uint8_t *)(buf), size, 0,
               (struct sockaddr *)&hnd->serv_addr, sizeof(hnd->serv_addr));

    if (sent_bytes != size) {
        PD_LOG_ERROR_MSG(
            "[SDC] UDP: sendto failed or partial send. Expected %ld, sent %ld: %s\n",
            (long)size, sent_bytes, strerror(errno));
        return -1;
    }

    SDC_LOG_INFO("[SDC] UDP sent %ld bytes\n", sent_bytes);
    return 0;
}

static int _recv_data_udp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len) {
    if (!hnd || hnd->sock == -1 || !buf || len <= 0) {
        PD_LOG_ERROR_MSG("[SDC] UDP: invalid arguments to recv.\n");
        return -1;
    }

    struct sockaddr_in peer_addr;
    socklen_t addr_len = sizeof(peer_addr);
    int bytes =
        recvfrom(hnd->sock, buf, len, 0,
                 (struct sockaddr *)&peer_addr, &addr_len);
    if (bytes < 0) {
        PD_LOG_ERROR_MSG("[SDC] UDP: recvfrom failed: %s\n", strerror(errno));
    }

    return bytes;
}

static int _set_conn_handler(sdc_init_config_s *config) {
    if (!config) {
        PD_LOG_ERROR_MSG("[SDC] Invalid config for connection handler.\n");
        return -1;
    }

    memset(&g_conn_handler.serv_addr, 0, sizeof(g_conn_handler.serv_addr));
    g_conn_handler.sock = -1;
    g_conn_handler.close = _close_sock;
    g_conn_proto = config->proto;

    if (config->proto == 1) {
        g_conn_handler.create = _create_tcp_sock;
        g_conn_handler.send = _send_data_tcp;
        g_conn_handler.recv = _recv_data_tcp;
    } else {
        g_conn_handler.create = _create_udp_sock;
        g_conn_handler.send = _send_data_udp;
        g_conn_handler.recv = _recv_data_udp;
    }

    return 0;
}

static int _alloc_config(sdc_config_s *config) {
    if (!config) return -1;

    config->ssid = (char *)malloc(64);
    if (config->ssid == NULL) {
        PD_LOG_ERROR_MSG("[SDC] Failed to allocate memory for SSID\n");
        return -1;
    }

    config->pwd = (char *)malloc(64);
    if (config->pwd == NULL) {
        PD_LOG_ERROR_MSG("[SDC] Failed to allocate memory for PWD\n");
        free(config->ssid);
        return -1;
    }

    config->ip_addr = (char *)malloc(32);
    if (config->ip_addr == NULL) {
        PD_LOG_ERROR_MSG("[SDC] Failed to allocate memory for IP_ADDR\n");
        free(config->ssid);
        free(config->pwd);
        return -1;
    }

    memset(config->ssid, 0, 64);
    memset(config->pwd, 0, 64);
    memset(config->ip_addr, 0, 32);

    return 0;
}

static void _free_config(sdc_config_s *config) {
    if (!config) return;

    if (config->ssid) {
        free(config->ssid);
        config->ssid = NULL;
    }

    if (config->pwd) {
        free(config->pwd);
        config->pwd = NULL;
    }

    if (config->ip_addr) {
        free(config->ip_addr);
        config->ip_addr = NULL;
    }
}

static int _sdc_set_ip(char *ipaddr) {
    if (!ipaddr) {
        PD_LOG_ERROR_MSG("[SDC] IP address string is NULL\n");
        return -1;
    }

    memset(g_ip_addr, 0, sizeof(g_ip_addr));
    strncpy(g_ip_addr, ipaddr, sizeof(g_ip_addr) - 1);
    g_ip_addr[sizeof(g_ip_addr) - 1] = '\0';

    PD_LOG_DEBUG_MSG("[SDC] set debugging IP %s\n", g_ip_addr);
    return 0;
}

static int _set_dump(int enable) {
    if (enable) {
        if (g_conn_handler.sock == -1) {
            if (g_conn_handler.create(&g_conn_handler) != 0) {
                PD_LOG_ERROR_MSG("[SDC] Failed to create socket for dump ON\n");
                return -1;
            }
        }

        g_sdc_state = SDC_DUMP_ON;
        PD_LOG_INFO_MSG("[SDC] SDC Dump ON\n");

    } else {
        g_conn_handler.close(&g_conn_handler);
        g_sdc_state = SDC_DUMP_OFF;
        PD_LOG_INFO_MSG("[SDC] SDC Dump OFF\n");
    }

    return 0;
}

static int _handle_softap_command(void) {
    SDC_LOG_INFO("[SDC] Fetched SoftAP info: SSID:%s PWD:%s \n",
                 g_sconfig.ssid,
                 g_sconfig.pwd);

    sdc_start_softap(g_sconfig.ssid, g_sconfig.pwd);
    return 0;
}

static int _handle_sta_command(void) {
    SDC_LOG_INFO("[SDC] Fetched STA info: SSID:%s PWD:%s IP:%s dump:%d\n",
                 g_sconfig.ssid,
                 g_sconfig.pwd,
                 g_sconfig.ip_addr,
                 g_sconfig.dump);

    sdc_connect_wifi(g_sconfig.ssid, g_sconfig.pwd);

    if (_sdc_set_ip(g_sconfig.ip_addr) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to set IP from STA config\n");
        return -1;
    }

    if (g_sconfig.dump == 1) {
        if (_set_dump(1) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to enable dump in _handle_sta_command\n");
            return -1;
        }
    } else {
        if (_set_dump(0) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to disable dump in _handle_sta_command\n");
            return -1;
        }
    }

    return 0;
}

static int _sdc_init(sdc_init_config_s *config) {
    if (g_sdc_state != SDC_UNINITIALIZED) {
        PD_LOG_ERROR_MSG("[SDC] SDC already started state(%d)\n", g_sdc_state);
        return -1;
    }

    if (!config) {
        PD_LOG_ERROR_MSG("[SDC] Init config is NULL\n");
        return -1;
    }

    if (sdc_send_module_init() != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to initialize send module.\n");
        return -1;
    }

    if (sdc_recv_module_init() != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to initialize receive module.\n");
        sdc_send_module_deinit();
        return -1;
    }

    if (_alloc_config(&g_sconfig) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to allocate config memory.\n");
        goto init_fail_cleanup;
    }

    if (sdc_get_target_info(&g_sconfig) != 0) {
        PD_LOG_ERROR_MSG("[SDC] target info file not exist or sdc_get_target_info failed.\n");
        goto init_fail_cleanup;
    }

    if (g_sconfig.softap == 1) {
        if (_handle_softap_command() != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to handle SoftAP command.\n");
            goto init_fail_cleanup;
        }
    } else {
        if (_set_conn_handler(config) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Connection handler not set due to invalid config.\n");
            goto init_fail_cleanup;
        }

        if (_handle_sta_command() != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to handle STA command.\n");
            goto init_fail_cleanup;
        }
    }

    PD_LOG_INFO_MSG("[SDC] SDC Initialized successfully. State: DUMP_ON\n");
    return 0;

init_fail_cleanup:
    sdc_recv_module_deinit();
    sdc_send_module_deinit();
    _free_config(&g_sconfig);
    return -1;
}

int sdc_set_dump(int enable) {
    if (g_sdc_state == SDC_UNINITIALIZED) {
        PD_LOG_ERROR_MSG("[SDC] SDC not initialized. Cannot set dump.\n");
        return -1;
    }
    return _set_dump(enable);
}

int sdc_init(void) {
    sdc_init_config_s config;
    config.proto = 0;
    return _sdc_init(&config);
}

int sdc_init_config(sdc_init_config_s *config) {
    if (!config) {
        PD_LOG_ERROR_MSG("[SDC] sdc_init_config: config is NULL\n");
        return -1;
    }
    return _sdc_init(config);
}

int sdc_deinit(void) {
    if (g_sdc_state == SDC_UNINITIALIZED) {
        PD_LOG_INFO_MSG("[SDC] SDC already deinitialized or not initialized.\n");
        return 0;
    }

    PD_LOG_INFO_MSG("[SDC] Deinitializing SDC...\n");

    sdc_recv_module_deinit();
    sdc_send_module_deinit();

    g_sdc_state = SDC_UNINITIALIZED;

    _free_config(&g_sconfig);

    g_conn_handler.close(&g_conn_handler);

    PD_LOG_INFO_MSG("[SDC] SDC deinitialized successfully.\n");
    return 0;
}
