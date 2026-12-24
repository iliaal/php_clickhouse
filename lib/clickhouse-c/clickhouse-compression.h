/*
 * clickhouse-compression.h -- compressed-frame layout, CityHash128, codec
 * vtable, and ready-made LZ4 / ZSTD chc_codec wrappers.
 *
 * Exactly one TU must `#define CHC_IMPLEMENTATION` before including;
 * the implementation uses static helpers from clickhouse.h.
 *
 * LZ4 wrapper (chc_lz4_codec_init) is compiled in by default & pulls
 * <lz4.h>; link -llz4. Define CHC_NO_LZ4 before including to opt out
 * (drops the include & the wrapper).
 *
 * ZSTD wrapper (chc_zstd_codec_init) is compiled in by default & pulls
 * <zstd.h>; link -lzstd. Define CHC_NO_ZSTD before including to opt out.
 *
 * Frame layout per the Native Format spec:
 *   clickhouse.com/docs/reference/interfaces/specs/NativeFormat#compression-frame
 *
 *   checksum covers everything from offset 16 (method + sizes + payload).
 *
 *   [ 16 B CityHash128 of the rest of the frame                ]
 *   [  1 B method (0x82 LZ4, 0x90 ZSTD, 0x02 none)              ]
 *   [  4 B LE: compressed_size_with_header (= 9 + payload bytes)]
 *   [  4 B LE: original_size                                    ]
 *   [    payload                                                ]
 *
 * The CityHash128 covers the method byte, the two size fields, and the
 * payload bytes -- i.e. everything starting at offset 16.
 */

#ifndef CLICKHOUSE_COMPRESSION_H
#define CLICKHOUSE_COMPRESSION_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "clickhouse.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Compression mode for client Data packets. Shared between
 * clickhouse-client.h and clickhouse-compression.h so consumers can
 * include the latter in isolation if driving frame format directly. */
typedef enum chc_compression {
    CHC_COMP_NONE = 0,
    CHC_COMP_LZ4  = 1,
    CHC_COMP_ZSTD = 2,
} chc_compression;

typedef struct chc_codec chc_codec;

struct chc_codec {
    void *ud;

    /* Compress src[0..src_len] into dst[0..dst_cap]. On success returns
     * CHC_OK and writes compressed-size into *dst_n. On insufficient
     * destination capacity returns CHC_ERR_OOM. */
    int (*lz4_compress)  (void *ud, const void *src, size_t src_len,
                          void *dst, size_t dst_cap, size_t *dst_n,
                          chc_err *err);
    /* original_size is the known uncompressed payload length. */
    int (*lz4_decompress)(void *ud, const void *src, size_t src_len,
                          void *dst, size_t original_size,
                          chc_err *err);

    int (*zstd_compress)  (void *ud, const void *src, size_t src_len,
                           void *dst, size_t dst_cap, size_t *dst_n,
                           chc_err *err);
    int (*zstd_decompress)(void *ud, const void *src, size_t src_len,
                           void *dst, size_t original_size,
                           chc_err *err);

    /* Worst-case compressed size for a payload of src_len bytes. May be
     * NULL; chc__compress_emit_frame() falls back to src_len + 256 +
     * src_len/255 in that case (LZ4's classic bound formula). */
    size_t (*lz4_bound) (size_t src_len);
    size_t (*zstd_bound)(size_t src_len);
};

/* Default chunk size for outgoing frames. The Native Format spec bounds
 * a frame at 1 GiB; we stay well under it at 64 KiB. */
#define CHC_COMPRESS_MAX_CHUNK 65535u

/* Received frame cap for both compressed & original size. Default matches
 * ClickHouse's DBMS_MAX_COMPRESSED_SIZE */
#ifndef CHC_MAX_FRAME_SIZE
#define CHC_MAX_FRAME_SIZE 0x40000000u
#endif
#if CHC_MAX_FRAME_SIZE > 0x7fffffff
#error "CHC_MAX_FRAME_SIZE exceeds LZ4 int sizes"
#endif

/* Internal-but-exported: 128-bit CityHash. Returned as the two 64-bit
 * halves the wire-format encodes (lo first, hi second). Frozen variant
 * the server uses. */
void chc_cityhash128(const void *data, size_t len,
                     uint64_t *out_lo, uint64_t *out_hi);

#ifndef CHC_NO_LZ4
/* Fill lz4_* slots of `out` with wrappers around <lz4.h>. Leaves zstd_*
 * untouched, so callers wanting both codecs can call both init helpers
 * on the same struct in either order. Caller links -llz4. */
void chc_lz4_codec_init(chc_codec *out);
#endif

#ifndef CHC_NO_ZSTD
/* Fill zstd_* slots of `out` with wrappers around <zstd.h>. Leaves lz4_*
 * untouched. Caller links -lzstd. */
void chc_zstd_codec_init(chc_codec *out);
#endif

#ifdef CHC_IMPLEMENTATION

#include <string.h>

/* ============================================================
 * CityHash128 (frozen v1.0.3 variant, ported from city.cc).
 * Original: Copyright (c) 2011 Google, Inc. (MIT license).
 * Short-string helpers live in clickhouse.h; this block layers
 * the 128-bit driver on top.
 * ============================================================ */

static uint64_t chc__city_rotate(uint64_t v, int s)
{
    return s == 0 ? v : ((v >> s) | (v << (64 - s)));
}

typedef struct { uint64_t a, b; } chc__u128;

static chc__u128
chc__city_weak_seeds(uint64_t w, uint64_t x, uint64_t y, uint64_t z,
                     uint64_t a, uint64_t b)
{
    a += w;
    b = chc__city_rotate(b + a + z, 21);
    uint64_t c = a;
    a += x;
    a += y;
    b += chc__city_rotate(a, 44);
    chc__u128 r = { a + z, b + c };
    return r;
}

static chc__u128 chc__city_weak_s(const char *s, uint64_t a, uint64_t b)
{
    return chc__city_weak_seeds(chc__city_fetch64(s),
                                chc__city_fetch64(s + 8),
                                chc__city_fetch64(s + 16),
                                chc__city_fetch64(s + 24),
                                a, b);
}

static chc__u128
chc__city_murmur(const char *s, size_t len, chc__u128 seed)
{
    uint64_t a = seed.a;
    uint64_t b = seed.b;
    uint64_t c = 0;
    uint64_t d = 0;
    if (len <= 16) {
        a = chc__city_shift_mix(a * chc__city_k1) * chc__city_k1;
        c = b * chc__city_k1 + chc__city_hash_len_0_to_16(s, len);
        d = chc__city_shift_mix(a + (len >= 8 ? chc__city_fetch64(s) : c));
    } else {
        c = chc__city_hash_len_16(chc__city_fetch64(s + len - 8) + chc__city_k1, a);
        d = chc__city_hash_len_16(b + len, c + chc__city_fetch64(s + len - 16));
        a += d;
        do {
            a ^= chc__city_shift_mix(chc__city_fetch64(s)     * chc__city_k1) * chc__city_k1;
            a *= chc__city_k1;
            b ^= a;
            c ^= chc__city_shift_mix(chc__city_fetch64(s + 8) * chc__city_k1) * chc__city_k1;
            c *= chc__city_k1;
            d ^= c;
            s   += 16;
            len -= 16;
        } while (len > 16);
    }
    a = chc__city_hash_len_16(a, c);
    b = chc__city_hash_len_16(d, b);
    chc__u128 r = { a ^ b, chc__city_hash_len_16(b, a) };
    return r;
}

static chc__u128
chc__city_hash128_with_seed(const char *s, size_t len, chc__u128 seed)
{
    if (len < 128) return chc__city_murmur(s, len, seed);

    chc__u128 v = {0}, w = {0};
    uint64_t x = seed.a, y = seed.b;
    uint64_t z = len * chc__city_k1;
    v.a = chc__city_rotate(y ^ chc__city_k1, 49) * chc__city_k1 + chc__city_fetch64(s);
    v.b = chc__city_rotate(v.a, 42) * chc__city_k1 + chc__city_fetch64(s + 8);
    w.a = chc__city_rotate(y + z, 35) * chc__city_k1 + x;
    w.b = chc__city_rotate(x + chc__city_fetch64(s + 88), 53) * chc__city_k1;

    do {
        x = chc__city_rotate(x + y + v.a + chc__city_fetch64(s + 16), 37) * chc__city_k1;
        y = chc__city_rotate(y + v.b + chc__city_fetch64(s + 48), 42) * chc__city_k1;
        x ^= w.b; y ^= v.a;
        z = chc__city_rotate(z ^ w.a, 33);
        v = chc__city_weak_s(s,      v.b * chc__city_k1, x + w.a);
        w = chc__city_weak_s(s + 32, z + w.b, y);
        { uint64_t tmp = z; z = x; x = tmp; }
        s += 64;
        x = chc__city_rotate(x + y + v.a + chc__city_fetch64(s + 16), 37) * chc__city_k1;
        y = chc__city_rotate(y + v.b + chc__city_fetch64(s + 48), 42) * chc__city_k1;
        x ^= w.b; y ^= v.a;
        z = chc__city_rotate(z ^ w.a, 33);
        v = chc__city_weak_s(s,      v.b * chc__city_k1, x + w.a);
        w = chc__city_weak_s(s + 32, z + w.b, y);
        { uint64_t tmp = z; z = x; x = tmp; }
        s += 64;
        len -= 128;
    } while (len >= 128);

    y += chc__city_rotate(w.a, 37) * chc__city_k0 + z;
    x += chc__city_rotate(v.a + z, 49) * chc__city_k0;
    for (size_t td = 0; td < len; ) {
        td += 32;
        y = chc__city_rotate(y - x, 42) * chc__city_k0 + v.b;
        w.a += chc__city_fetch64(s + len - td + 16);
        x = chc__city_rotate(x, 49) * chc__city_k0 + w.a;
        w.a += v.a;
        v = chc__city_weak_s(s + len - td, v.a, v.b);
    }
    x = chc__city_hash_len_16(x, v.a);
    y = chc__city_hash_len_16(y, w.a);
    chc__u128 r = { chc__city_hash_len_16(x + v.b, w.b) + y,
                    chc__city_hash_len_16(x + w.b, y + v.b) };
    return r;
}

static chc__u128 chc__city_hash128_impl(const char *s, size_t len)
{
    chc__u128 seed;
    if (len >= 16) {
        seed.a = chc__city_fetch64(s) ^ chc__city_k3;
        seed.b = chc__city_fetch64(s + 8);
        return chc__city_hash128_with_seed(s + 16, len - 16, seed);
    } else if (len >= 8) {
        seed.a = chc__city_fetch64(s) ^ (len * chc__city_k0);
        seed.b = chc__city_fetch64(s + len - 8) ^ chc__city_k1;
        return chc__city_hash128_with_seed(NULL, 0, seed);
    } else {
        seed.a = chc__city_k0;
        seed.b = chc__city_k1;
        return chc__city_hash128_with_seed(s, len, seed);
    }
}

void
chc_cityhash128(const void *data, size_t len,
                uint64_t *out_lo, uint64_t *out_hi)
{
    chc__u128 r = chc__city_hash128_impl((const char *) data, len);
    *out_lo = r.a;
    *out_hi = r.b;
}

/* ============================================================
 * Frame I/O
 * ============================================================ */

#define CHC__COMP_LZ4  0x82u
#define CHC__COMP_ZSTD 0x90u
#define CHC__COMP_HEADER_BYTES 9u

/* lz4-style fallback bound. */
static size_t chc__comp_default_bound(size_t n)
{
    return n > SIZE_MAX - 256 - n / 255 ? 0 : n + 256 + n / 255;
}

/* Write one compressed frame to io. Caller has already supplied the
 * codec for the chosen method. */
static int
chc__comp_emit_frame(chc_io *io, const chc_codec *codec, chc_compression m,
                     const void *src, size_t src_len,
                     const chc_alloc *al, chc_err *err)
{
    int rc;
    uint8_t method;
    size_t bound;
    if (src_len > UINT32_MAX)
        return chc__err_set(err, CHC_ERR_USAGE, "compression frame exceeds wire size");
    switch (m) {
    case CHC_COMP_LZ4:
        method = CHC__COMP_LZ4;
        bound = codec->lz4_bound ? codec->lz4_bound(src_len)
                                 : chc__comp_default_bound(src_len);
        break;
    case CHC_COMP_ZSTD:
        method = CHC__COMP_ZSTD;
        bound = codec->zstd_bound ? codec->zstd_bound(src_len)
                                  : chc__comp_default_bound(src_len);
        break;
    default:
        return chc__err_set(err, CHC_ERR_USAGE,
                            "chc__comp_emit_frame: unsupported method");
    }
    if (!bound || bound > SIZE_MAX - CHC__COMP_HEADER_BYTES)
        return chc__err_set(err, CHC_ERR_OOM, "compression buffer size overflow");
    size_t buf_cap = CHC__COMP_HEADER_BYTES + bound;
    uint8_t *buf = chc__alloc(al, buf_cap, err);
    if (!buf) return CHC_ERR_OOM;

    size_t comp_sz = 0;
    if (m == CHC_COMP_LZ4) {
        rc = codec->lz4_compress(codec->ud, src, src_len,
                                 buf + CHC__COMP_HEADER_BYTES,
                                 buf_cap - CHC__COMP_HEADER_BYTES,
                                 &comp_sz, err);
    } else {
        rc = codec->zstd_compress(codec->ud, src, src_len,
                                  buf + CHC__COMP_HEADER_BYTES,
                                  buf_cap - CHC__COMP_HEADER_BYTES,
                                  &comp_sz, err);
    }
    if (rc != CHC_OK) { al->free(al->ud, buf, buf_cap); return rc; }
    if (comp_sz > UINT32_MAX - CHC__COMP_HEADER_BYTES || comp_sz > bound) {
        al->free(al->ud, buf, buf_cap);
        return chc__err_set(err, CHC_ERR_USAGE, "compressed frame exceeds wire size");
    }

    uint32_t comp_with_hdr = (uint32_t) (comp_sz + CHC__COMP_HEADER_BYTES);
    uint32_t orig = (uint32_t) src_len;
    uint32_t comp_le = chc__bswap32(comp_with_hdr);
    uint32_t orig_le = chc__bswap32(orig);
    buf[0] = method;
    memcpy(buf + 1, &comp_le, sizeof comp_le);
    memcpy(buf + 5, &orig_le, sizeof orig_le);

    uint64_t lo, hi;
    chc_cityhash128(buf, CHC__COMP_HEADER_BYTES + comp_sz, &lo, &hi);

    rc = chc__write_u64_le(io, lo, err);
    if (rc == CHC_OK) rc = chc__write_u64_le(io, hi, err);
    if (rc == CHC_OK) rc = chc__write_bytes(io, buf,
                                            CHC__COMP_HEADER_BYTES + comp_sz, err);
    al->free(al->ud, buf, buf_cap);
    return rc;
}

/* Mem sink chc_io. Used to capture a block's bytes before compressing. */
typedef struct chc__mem_sink {
    uint8_t         *buf;
    size_t           cap;
    size_t           len;
    const chc_alloc *al;
    int              oom;
} chc__mem_sink;

static int
chc__mem_sink_write(void *ud, const void *p, size_t n, chc_err *err)
{
    chc__mem_sink *s = ud;
    if (s->oom) return chc__err_set(err, CHC_ERR_OOM, "mem sink oom");
    if (n > SIZE_MAX - s->len) {
        s->oom = 1;
        return chc__err_set(err, CHC_ERR_OOM, "mem sink size overflow");
    }
    size_t need = s->len + n;
    if (need > s->cap) {
        size_t new_cap = s->cap ? s->cap : 4096;
        while (new_cap < need) {
            if (new_cap > SIZE_MAX / 2) { new_cap = need; break; }
            new_cap *= 2;
        }
        uint8_t *nb = chc__realloc(s->al, s->buf, s->cap, new_cap, err);
        if (!nb) { s->oom = 1; return CHC_ERR_OOM; }
        s->buf = nb; s->cap = new_cap;
    }
    memcpy(s->buf + s->len, p, n);
    s->len += n;
    return CHC_OK;
}

CHC_MAYBE_UNUSED static void
chc__mem_sink_init(chc__mem_sink *s, chc_io *io, const chc_alloc *al)
{
    *s = (chc__mem_sink) { .al = al };
    *io = (chc_io) { .ud = s, .write = chc__mem_sink_write };
}

CHC_MAYBE_UNUSED static void
chc__mem_sink_free(chc__mem_sink *s)
{
    s->al->free(s->al->ud, s->buf, s->cap);
    s->buf = NULL;
    s->cap = s->len = 0;
}

/* chc_io compressing every `chunk` bytes written into one
 * frame on `out`, so a body never sits uncompressed whole. */
typedef struct chc__frame_sink {
    chc_io          *out;
    const chc_codec *codec;
    chc_compression  m;
    const chc_alloc *al;
    uint8_t         *buf;
    size_t           len;
    size_t           total;
    size_t           chunk;
} chc__frame_sink;

static int
chc__frame_sink_write(void *ud, const void *p, size_t n, chc_err *err)
{
    chc__frame_sink *s = ud;
    const uint8_t *src = p;
    s->total += n;
    while (n) {
        if (!s->len && n >= s->chunk) {
            int rc = chc__comp_emit_frame(s->out, s->codec, s->m, src,
                                          s->chunk, s->al, err);
            if (rc != CHC_OK) return rc;
            src += s->chunk;
            n   -= s->chunk;
            continue;
        }
        size_t take = s->chunk - s->len;
        if (take > n) take = n;
        memcpy(s->buf + s->len, src, take);
        s->len += take;
        src    += take;
        n      -= take;
        if (s->len == s->chunk) {
            s->len = 0;
            int rc = chc__comp_emit_frame(s->out, s->codec, s->m, s->buf,
                                          s->chunk, s->al, err);
            if (rc != CHC_OK) return rc;
        }
    }
    return CHC_OK;
}

/* `chunk` is the frame's uncompressed size & must not be 0. */
CHC_MAYBE_UNUSED static int
chc__frame_sink_init(chc__frame_sink *s, chc_io *io, chc_io *out,
                     const chc_codec *codec, chc_compression m,
                     size_t chunk, const chc_alloc *al, chc_err *err)
{
    *s = (chc__frame_sink) { .out = out, .codec = codec, .m = m, .al = al,
                             .chunk = chunk };
    *io = (chc_io) { .ud = s, .write = chc__frame_sink_write };
    s->buf = chc__alloc(al, chunk, err);
    return s->buf ? CHC_OK : CHC_ERR_OOM;
}

/* Emit the partial last frame and release the staging buffer */
CHC_MAYBE_UNUSED static int
chc__frame_sink_finish(chc__frame_sink *s, int rc, chc_err *err)
{
    if (rc == CHC_OK && s->len)
        rc = chc__comp_emit_frame(s->out, s->codec, s->m, s->buf, s->len,
                                  s->al, err);
    if (s->buf) s->al->free(s->al->ud, s->buf, s->chunk);
    s->buf = NULL;
    s->len = 0;
    return rc;
}

/* Emit a buffered block as one or more compressed frames to io. A zero
 * max_chunk emits one frame. */
CHC_MAYBE_UNUSED static int
chc__comp_emit_chunks_sized(chc_io *io, const chc_codec *codec, chc_compression m,
                      const void *src, size_t src_len, size_t max_chunk,
                      const chc_alloc *al, chc_err *err)
{
    const uint8_t *p = src;
    size_t left = src_len;
    while (left) {
        size_t take = max_chunk && left > max_chunk ? max_chunk : left;
        int rc = chc__comp_emit_frame(io, codec, m, p, take, al, err);
        if (rc != CHC_OK) return rc;
        p    += take;
        left -= take;
    }
    return CHC_OK;
}

/* ---------- decompression side ---------- */

/* Adapter chc_io that produces decompressed bytes from a compressed
 * frame stream sourced from a chc_in. Each "frame" is read on demand;
 * we hold one frame's uncompressed bytes in scratch. */
typedef struct chc__decomp_src {
    chc_in          *raw;
    const chc_codec *codec;
    const chc_alloc *al;
    uint8_t         *frame_buf;
    size_t           frame_cap;
    size_t           frame_pos;
    size_t           frame_fill;
    uint8_t         *comp_buf;
    size_t           comp_cap;
    size_t           empty_frames;
} chc__decomp_src;

/* Valid empty frames carry nothing, so an endless run of them never makes
 * progress or waits for the peer. */
#ifndef CHC_MAX_EMPTY_FRAMES
#define CHC_MAX_EMPTY_FRAMES 64u
#endif

/* Pass verified if chc__decomp_frame_ready already checked this frame's hash. */
static int
chc__decomp_read_frame(chc__decomp_src *s, bool verified, chc_err *err)
{
    uint64_t lo, hi;
    int rc = chc__read_u64_le(s->raw, &lo, err);
    if (rc) return rc;
    rc = chc__read_u64_le(s->raw, &hi, err); if (rc) return rc;
    uint8_t header[CHC__COMP_HEADER_BYTES];
    rc = chc__read_bytes(s->raw, header, CHC__COMP_HEADER_BYTES, err);
    if (rc) return rc;
    uint8_t method = header[0];
    if (CHC_PHP_COMPAT && method != CHC__COMP_LZ4 && method != CHC__COMP_ZSTD)
        return chc__err_set(err, CHC_ERR_PROTOCOL, "unsupported compression method %u", method);
    uint32_t comp_with_hdr, orig;
    memcpy(&comp_with_hdr, header + 1, sizeof comp_with_hdr);
    memcpy(&orig, header + 5, sizeof orig);
    comp_with_hdr = chc__bswap32(comp_with_hdr);
    orig = chc__bswap32(orig);
    if (comp_with_hdr < CHC__COMP_HEADER_BYTES)
        return chc__err_set(err, CHC_ERR_PROTOCOL,
            CHC_PHP_COMPAT ? "compressed block size %u is smaller than header, data is likely corrupted"
                           : "compressed frame too short: %u", comp_with_hdr);
    if (comp_with_hdr > CHC_MAX_FRAME_SIZE)
        return chc__err_set(err, CHC_ERR_PROTOCOL,
            CHC_PHP_COMPAT ? "compressed block size %u exceeds maximum allowed, data is likely corrupted"
                           : "compressed frame oversized: %u", comp_with_hdr);
    if (CHC_PHP_COMPAT && orig > CHC_MAX_FRAME_SIZE)
        return chc__err_set(err, CHC_ERR_PROTOCOL,
            "decompressed block size %u exceeds maximum allowed, data is likely corrupted", orig);
    /* ClickHouse never writes empty frames. PHP compatibility mode keeps
     * accepting a bounded run of them, as the previous client did. */
    if ((!CHC_PHP_COMPAT && !orig) || orig > CHC_MAX_FRAME_SIZE)
        return chc__err_set(err, CHC_ERR_PROTOCOL,
            "compressed frame original size invalid: %u", orig);
    int (*decompress)(void *, const void *, size_t, void *, size_t, chc_err *);
    switch (method) {
    case CHC__COMP_LZ4:
        decompress = s->codec ? s->codec->lz4_decompress : NULL;
        break;
    case CHC__COMP_ZSTD:
        decompress = s->codec ? s->codec->zstd_decompress : NULL;
        break;
    default:
        return chc__err_set(err, CHC_ERR_PROTOCOL,
            CHC_PHP_COMPAT ? "unsupported compression method %u"
                           : "unknown compression method 0x%02x", method);
    }
    if (!decompress)
        return chc__err_set(err, CHC_ERR_USAGE,
            "%s frame received but no codec configured",
            method == CHC__COMP_LZ4 ? "LZ4" : "ZSTD");
    /* No frame decompresses past its codec's best ratio: LZ4 emits at most
     * 255 bytes per input byte, and every ZSTD block spends at least three
     * header bytes on at most 128 KiB. Reject a larger declared size before
     * reserving the output buffer for it. */
    if (CHC_PHP_COMPAT) {
        uint64_t body = comp_with_hdr - CHC__COMP_HEADER_BYTES;
        uint64_t bound = method == CHC__COMP_LZ4 ? body * 255 + 64 : (body / 3 + 1) * 131072;
        if (orig > bound)
            return chc__err_set(err, CHC_ERR_PROTOCOL,
                "decompressed block size %u exceeds what %u compressed bytes can hold, data is likely corrupted",
                orig, comp_with_hdr);
    }

    size_t payload = comp_with_hdr - CHC__COMP_HEADER_BYTES;
    const uint8_t *comp;
    if (CHC__IOLESS(s->raw)) {
        chc_in *raw = s->raw;
        if (chc_in_available(raw) < payload)
            return chc__err_set(err, CHC_WOULD_BLOCK, "incomplete compressed frame");
        comp = raw->buf + raw->pos - CHC__COMP_HEADER_BYTES;
        raw->pos += payload;
        raw->consumed += payload;
    } else {
        /* Hash header and payload together. */
        if (CHC__COMP_HEADER_BYTES > s->comp_cap) {
            uint8_t *nb = chc__realloc(s->al, s->comp_buf, s->comp_cap,
                                       CHC__COMP_HEADER_BYTES, err);
            if (!nb) return CHC_ERR_OOM;
            s->comp_buf = nb; s->comp_cap = CHC__COMP_HEADER_BYTES;
        }
        memcpy(s->comp_buf, header, CHC__COMP_HEADER_BYTES);
        rc = chc__read_growing(s->raw, &s->comp_buf, &s->comp_cap,
                               CHC__COMP_HEADER_BYTES, comp_with_hdr, 4u << 20, false, err);
        if (rc) return rc;
        comp = s->comp_buf;
    }

    if (!verified) {
        uint64_t got_lo, got_hi;
        chc_cityhash128(comp, comp_with_hdr, &got_lo, &got_hi);
        if (got_lo != lo || got_hi != hi)
            return chc__err_set(err, CHC_ERR_PROTOCOL,
                CHC_PHP_COMPAT ? "data was corrupted" : "compressed frame hash mismatch");
    }

    if (orig > s->frame_cap) {
        uint8_t *nb = chc__realloc(s->al, s->frame_buf, s->frame_cap,
                                   orig, err);
        if (!nb) return CHC_ERR_OOM;
        s->frame_buf = nb; s->frame_cap = orig;
    }
    uint8_t empty_output = 0;
    void *output = orig ? (void *) s->frame_buf : (void *) &empty_output;
    rc = decompress(s->codec->ud, comp + CHC__COMP_HEADER_BYTES,
                    payload, output, orig, err);
    if (rc) return rc;
    s->frame_pos = 0;
    s->frame_fill = orig;
    if (orig) {
        s->empty_frames = 0;
    } else if (++s->empty_frames > CHC_MAX_EMPTY_FRAMES) {
        return chc__err_set(err, CHC_ERR_PROTOCOL,
            "more than %u consecutive empty compressed frames", CHC_MAX_EMPTY_FRAMES);
    }
    return CHC_OK;
}

/* Check for a complete frame with a matching hash. A compressed block
 * has no end marker before the next packet. */
CHC_MAYBE_UNUSED static bool
chc__decomp_frame_ready(const chc__decomp_src *s)
{
    const chc_in *in = s->raw;
    size_t avail = in->fill - in->pos;
    if (avail < 16 + CHC__COMP_HEADER_BYTES) return false;
    const uint8_t *p = in->buf + in->pos;
    uint32_t comp_with_hdr;
    memcpy(&comp_with_hdr, p + 17, sizeof comp_with_hdr);
    comp_with_hdr = chc__bswap32(comp_with_hdr);
    if (comp_with_hdr < CHC__COMP_HEADER_BYTES || comp_with_hdr > avail - 16)
        return false;
    uint64_t lo, hi, got_lo, got_hi;
    memcpy(&lo, p, sizeof lo);
    memcpy(&hi, p + 8, sizeof hi);
    chc_cityhash128(p + 16, comp_with_hdr, &got_lo, &got_hi);
    return got_lo == chc__bswap64(lo) && got_hi == chc__bswap64(hi);
}

static int
chc__decomp_io_read(void *ud, void *buf, size_t len, size_t *out_n,
                    chc_err *err)
{
    chc__decomp_src *s = ud;
    if (!len) { *out_n = 0; return CHC_OK; }
    while (s->frame_pos == s->frame_fill) {
        int rc = chc__decomp_read_frame(s, false, err);
        if (rc) { *out_n = 0; return rc; }
    }
    size_t avail = s->frame_fill - s->frame_pos;
    size_t take  = len < avail ? len : avail;
    memcpy(buf, s->frame_buf + s->frame_pos, take);
    s->frame_pos += take;
    *out_n = take;
    return CHC_OK;
}

static void
chc__decomp_src_init(chc__decomp_src *s, chc_in *raw, const chc_codec *codec,
                     const chc_alloc *al, chc_io *out_io)
{
    *s = (chc__decomp_src) { .raw = raw, .codec = codec, .al = al };
    *out_io = (chc_io) { .ud = s, .read = chc__decomp_io_read };
}

static void
chc__decomp_src_free(chc__decomp_src *s)
{
    s->al->free(s->al->ud, s->frame_buf, s->frame_cap);
    s->al->free(s->al->ud, s->comp_buf,  s->comp_cap);
    s->frame_buf = s->comp_buf = NULL;
    s->frame_cap = s->comp_cap = 0;
}

/* ============================================================
 * LZ4 adapter (opt out with CHC_NO_LZ4 before including).
 * ============================================================ */

#ifndef CHC_NO_LZ4

#include <lz4.h>

static int
chc__lz4_compress(void *ud, const void *src, size_t src_len,
                  void *dst, size_t dst_cap, size_t *dst_n, chc_err *err)
{
    (void) ud;
    if (src_len > (size_t) LZ4_MAX_INPUT_SIZE)
        return chc__err_set(err, CHC_ERR_USAGE,
                            "LZ4 input too big: %zu", src_len);
    int n = LZ4_compress_default((const char *) src, (char *) dst,
                                 (int) src_len, (int) dst_cap);
    if (n <= 0)
        return chc__err_set(err, CHC_ERR_OOM,
                            "LZ4_compress_default failed (rc=%d)", n);
    *dst_n = (size_t) n;
    return CHC_OK;
}

static int
chc__lz4_decompress(void *ud, const void *src, size_t src_len,
                    void *dst, size_t original, chc_err *err)
{
    (void) ud;
    int n = LZ4_decompress_safe((const char *) src, (char *) dst,
                                (int) src_len, (int) original);
    if (n < 0 && CHC_PHP_COMPAT)
        return chc__err_set(err, CHC_ERR_PROTOCOL, "can't decompress LZ4-encoded data");
    if (n < 0 || (size_t) n != original)
        return chc__err_set(err, CHC_ERR_PROTOCOL,
                            CHC_PHP_COMPAT ? "LZ4-encoded block decompressed to %d bytes, expected %zu"
                                           : "LZ4_decompress_safe rc=%d, expected %zu",
                            n, original);
    return CHC_OK;
}

static size_t chc__lz4_bound(size_t n)
{
    return n > (size_t) LZ4_MAX_INPUT_SIZE ? 0 : (size_t) LZ4_compressBound((int) n);
}

void
chc_lz4_codec_init(chc_codec *out)
{
    out->ud             = NULL;
    out->lz4_compress   = chc__lz4_compress;
    out->lz4_decompress = chc__lz4_decompress;
    out->lz4_bound      = chc__lz4_bound;
}

#endif /* !CHC_NO_LZ4 */

/* ============================================================
 * ZSTD adapter (opt out with CHC_NO_ZSTD before including).
 * ============================================================ */

#ifndef CHC_NO_ZSTD

#include <zstd.h>

#ifndef CHC_ZSTD_COMPRESSION_LEVEL
#define CHC_ZSTD_COMPRESSION_LEVEL ZSTD_CLEVEL_DEFAULT
#endif

static int
chc__zstd_compress(void *ud, const void *src, size_t src_len,
                   void *dst, size_t dst_cap, size_t *dst_n, chc_err *err)
{
    (void) ud;
    size_t n = ZSTD_compress(dst, dst_cap, src, src_len, CHC_ZSTD_COMPRESSION_LEVEL);
    if (ZSTD_isError(n))
        return chc__err_set(err, CHC_ERR_OOM,
                            "ZSTD_compress failed: %s", ZSTD_getErrorName(n));
    *dst_n = n;
    return CHC_OK;
}

static int
chc__zstd_decompress(void *ud, const void *src, size_t src_len,
                     void *dst, size_t original, chc_err *err)
{
    (void) ud;
    size_t n = ZSTD_decompress(dst, original, src, src_len);
    if (ZSTD_isError(n))
        return chc__err_set(err, CHC_ERR_PROTOCOL,
                            CHC_PHP_COMPAT ? "can't decompress ZSTD-encoded data, ZSTD error: %s"
                                           : "ZSTD_decompress failed: %s", ZSTD_getErrorName(n));
    if (n != original)
        return chc__err_set(err, CHC_ERR_PROTOCOL,
                            CHC_PHP_COMPAT ? "ZSTD-encoded block decompressed to %zu bytes, expected %zu"
                                           : "ZSTD_decompress produced %zu bytes, expected %zu",
                            n, original);
    return CHC_OK;
}

static size_t chc__zstd_bound(size_t n) { return ZSTD_compressBound(n); }

void
chc_zstd_codec_init(chc_codec *out)
{
    out->ud              = NULL;
    out->zstd_compress   = chc__zstd_compress;
    out->zstd_decompress = chc__zstd_decompress;
    out->zstd_bound      = chc__zstd_bound;
}

#endif /* !CHC_NO_ZSTD */

#endif /* CHC_IMPLEMENTATION */

#ifdef __cplusplus
}
#endif

#endif /* CLICKHOUSE_COMPRESSION_H */
