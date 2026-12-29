#pragma once
#include <CNIOBoringSSL_rand.h>

// BoringSSL does not have this function.
#define RAND_priv_bytes(buf, num) RAND_bytes((buf), (num))
