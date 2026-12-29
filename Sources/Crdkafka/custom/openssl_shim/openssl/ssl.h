#pragma once
#include <CNIOBoringSSL_ssl.h>
#include <CNIOBoringSSL_x509.h>
// librdkafka calls HMAC() without including its header.
#include <CNIOBoringSSL_hmac.h>

// BoringSSL does not have this function. Inline, so that an app which also links OpenSSL gets no duplicate symbol.
static inline int SSL_CTX_use_cert_and_key(SSL_CTX *ctx, X509 *cert, EVP_PKEY *pkey, STACK_OF(X509) *chain, int override) {
    (void)override;
    if (cert != NULL && SSL_CTX_use_certificate(ctx, cert) != 1) return 0;
    if (pkey != NULL && SSL_CTX_use_PrivateKey(ctx, pkey) != 1) return 0;
    for (size_t i = 0; chain != NULL && i < sk_X509_num(chain); i++)
        if (SSL_CTX_add1_chain_cert(ctx, sk_X509_value(chain, i)) != 1) return 0;
    return 1;
}
