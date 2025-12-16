#include "sensor_data_collect/sensor_data_collect_connectivity_handler.h"

#include <netdb.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <wifi_manager/wifi_manager.h>

#include "pd_log.h"

static sem_t g_wm_sem;
static void _wt_sta_connected(wifi_manager_cb_msg_s msg, void *arg);
static void _wt_softap_sta_join(wifi_manager_cb_msg_s msg, void *arg);
static void _wt_softap_sta_leave(wifi_manager_cb_msg_s msg, void *arg);

static wifi_manager_cb_s g_csi_wifi_callbacks = {
    _wt_sta_connected,
    NULL,
    _wt_softap_sta_join,
    _wt_softap_sta_leave,
    NULL,
};

static wifi_manager_ap_config_s g_ap_config; // save the details of wifi
static wifi_manager_result_e g_conn_result = WIFI_MANAGER_FAIL;

static void _wt_sta_connected(wifi_manager_cb_msg_s msg, void *arg) {
    (void)arg;
    PD_LOG_INFO_MSG("[SDC] [CONN_EVT] res(%d)\n", msg.res);
    g_conn_result = msg.res;
    sem_post(&g_wm_sem);
}

void _wt_softap_sta_join(wifi_manager_cb_msg_s msg, void *arg) {
    (void)arg;
    PD_LOG_INFO_MSG("[SDC] -->%s res(%d)\n", __func__, msg.res);
}

void _wt_softap_sta_leave(wifi_manager_cb_msg_s msg, void *arg) {
    (void)arg;
    PD_LOG_INFO_MSG("[SDC] -->%s res(%d)\n", __func__, msg.res);
}

int sdc_connect_wifi(char *target_ssid, char *target_pwd) {
    PD_LOG_INFO_MSG("Connecting to %s...\n", target_ssid);

    wifi_manager_result_e wres = WIFI_MANAGER_SUCCESS;
    wres = wifi_manager_init(&g_csi_wifi_callbacks);

    if (wres != WIFI_MANAGER_SUCCESS) {
        PD_LOG_ERROR_MSG("[SDC] fail to initialize wifi manager, ret: %d\n", wres);
        // return 0; // TODO
    }

    int res = sem_init(&g_wm_sem, 0, 0);
    if (res != 0) {
        PD_LOG_ERROR_MSG("[SDC] [sample] fail to init semaphore\n");
        // TODO return
    }

    int len_ssid = strlen(target_ssid);
    int len_pwd = strlen(target_pwd);

    strncpy(g_ap_config.ssid, target_ssid, WIFIMGR_SSID_LEN - 1);
    g_ap_config.ssid_length = len_ssid;
    g_ap_config.ssid[len_ssid] = '\0';

    strncpy(g_ap_config.passphrase, target_pwd, WIFIMGR_PASSPHRASE_LEN - 1);
    g_ap_config.passphrase[len_pwd] = '\0';

    g_ap_config.ap_auth_type = WIFI_MANAGER_AUTH_WPA2_PSK;
    g_ap_config.ap_crypto_type = WIFI_MANAGER_CRYPTO_NONE;

    while (1) {
        wres = wifi_manager_connect_ap(&g_ap_config);
        if (wres != WIFI_MANAGER_SUCCESS) {
            PD_LOG_ERROR_MSG("[SDC] failed to connect to %s, ret: %d\n",
                             target_ssid, wres);
            return 0;
        } else {
            PD_LOG_INFO_MSG(
                "[SDC] connected to %s, ip addr can be checked using ifconfig\n",
                target_ssid);
        }

        break;
    }

    sem_wait(&g_wm_sem);
    if (g_conn_result == WIFI_MANAGER_SUCCESS) {
        PD_LOG_INFO_MSG("[SDC] connection is established\n");
    }

    sem_destroy(&g_wm_sem);
    return 1;
}

int sdc_start_softap(char *target_ssid, char *target_pwd) {
    wifi_manager_result_e wres = WIFI_MANAGER_SUCCESS;
    wres = wifi_manager_init(&g_csi_wifi_callbacks);

    if (wres != WIFI_MANAGER_SUCCESS) {
        PD_LOG_ERROR_MSG("[SDC] fail to initialize wifi manager, ret: %d\n", wres);
        return -1;
    }

    int len_ssid = strlen(target_ssid);
    int len_pwd = strlen(target_pwd);

    wifi_manager_softap_config_s ap_config;
    strncpy(ap_config.ssid, target_ssid, WIFIMGR_SSID_LEN - 1);
    ap_config.ssid[len_ssid] = '\0';

    strncpy(ap_config.passphrase, target_pwd, WIFIMGR_PASSPHRASE_LEN - 1);
    ap_config.passphrase[len_pwd] = '\0';

    ap_config.channel = 1;

    wres = wifi_manager_set_mode(SOFTAP_MODE, &ap_config);
    if (wres != WIFI_MANAGER_SUCCESS) {
        printf("[SDC] Run SoftAP Fail\n");
        return -1;
    }

    return 0;
}