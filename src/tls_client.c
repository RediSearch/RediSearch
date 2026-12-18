/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "tls_client.h"

#include <openssl/ssl.h>
#include <string.h>

#include "config.h"
#include "hiredis/hiredis_ssl.h"
#include "rmalloc.h"

struct TLSClientConfig {
  char *keyFile;
  char *certFile;
  char *caFile;
  char *keyPass;
};

static char *readConfigString(RedisModuleCtx *ctx, const char *name) {
  RedisModuleString *value = getRedisConfigValue(ctx, name);
  if (!value) return NULL;
  char *copy = rm_strdup(RedisModule_StringPtrLen(value, NULL));
  RedisModule_FreeString(ctx, value);
  return copy;
}

TLSClientConfig *TLSClientConfig_Read(RedisModuleCtx *ctx) {
  TLSClientConfig *config = rm_calloc(1, sizeof(*config));
  config->keyFile = readConfigString(ctx, "tls-key-file");
  config->certFile = readConfigString(ctx, "tls-cert-file");
  config->caFile = readConfigString(ctx, "tls-ca-cert-file");
  config->keyPass = readConfigString(ctx, "tls-key-file-pass");
  if (!config->keyFile || !config->certFile || !config->caFile) {
    TLSClientConfig_Free(config);
    return NULL;
  }
  return config;
}

void TLSClientConfig_Free(TLSClientConfig *config) {
  if (!config) return;
  rm_free(config->keyFile);
  rm_free(config->certFile);
  rm_free(config->caFile);
  rm_free(config->keyPass);
  rm_free(config);
}

// Userdata is the key file's password, or NULL when it has none.
static int passwordCallback(char *buf, int size, int rwflag, void *u) {
  const char *pass = u;
  if (!pass) return -1;
  size_t len = strlen(pass);
  if (len > (size_t)size) return -1;
  memcpy(buf, pass, len);
  return (int)len;
}

static SSL_CTX *createSSLContext(const TLSClientConfig *config, const char **error) {
  SSL_CTX *ssl_ctx = SSL_CTX_new(SSLv23_client_method());
  if (!ssl_ctx) {
    *error = redisSSLContextGetError(REDIS_SSL_CTX_CREATE_FAILED);
    return NULL;
  }
  SSL_CTX_set_options(ssl_ctx, SSL_OP_NO_SSLv2 | SSL_OP_NO_SSLv3);
  SSL_CTX_set_verify(ssl_ctx, SSL_VERIFY_PEER, NULL);
  // Always set: without it, an encrypted key with no password configured blocks reading stdin.
  SSL_CTX_set_default_passwd_cb(ssl_ctx, passwordCallback);
  SSL_CTX_set_default_passwd_cb_userdata(ssl_ctx, config->keyPass);

  redisSSLContextError err = REDIS_SSL_CTX_NONE;
  if (!SSL_CTX_load_verify_locations(ssl_ctx, config->caFile, NULL)) {
    err = REDIS_SSL_CTX_CA_CERT_LOAD_FAILED;
  } else if (!SSL_CTX_use_certificate_chain_file(ssl_ctx, config->certFile)) {
    err = REDIS_SSL_CTX_CLIENT_CERT_LOAD_FAILED;
  } else if (!SSL_CTX_use_PrivateKey_file(ssl_ctx, config->keyFile, SSL_FILETYPE_PEM)) {
    err = REDIS_SSL_CTX_PRIVATE_KEY_LOAD_FAILED;
  }
  // The context outlives `config`, so it must not keep a pointer into it.
  SSL_CTX_set_default_passwd_cb_userdata(ssl_ctx, NULL);
  if (err != REDIS_SSL_CTX_NONE) {
    *error = redisSSLContextGetError(err);
    SSL_CTX_free(ssl_ctx);
    return NULL;
  }
  return ssl_ctx;
}

int TLSClient_Bind(redisContext *c, const TLSClientConfig *config, const char **error) {
  SSL_CTX *ssl_ctx = createSSLContext(config, error);
  if (!ssl_ctx) return REDIS_ERR;
  SSL *ssl = SSL_new(ssl_ctx);
  SSL_CTX_free(ssl_ctx);
  if (!ssl) {
    *error = "Error creating SSL object";
    return REDIS_ERR;
  }
  if (redisInitiateSSL(c, ssl) != REDIS_OK) {
    *error = c->err ? c->errstr : "Unknown error";
    SSL_free(ssl);
    return REDIS_ERR;
  }
  return REDIS_OK;
}
