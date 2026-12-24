#include <stddef.h>
#include <stdint.h>
#include <string.h>

#if defined(__ARM_FEATURE_CRC32) && defined(__aarch64__)
#include <arm_acle.h>
#endif

uint32_t bloom_crc32c(const unsigned char *data, size_t length)
{
    uint32_t crc = UINT32_MAX;
#if defined(__ARM_FEATURE_CRC32) && defined(__aarch64__)
    while (length >= 8) {
        uint64_t word;
        memcpy(&word, data, sizeof(word));
        crc = __crc32cd(crc, word);
        data += 8;
        length -= 8;
    }
    while (length--)
        crc = __crc32cb(crc, *data++);
#else
    while (length--) {
        crc ^= *data++;
        for (unsigned bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ (0x82f63b78u & (0u - (crc & 1u)));
    }
#endif
    return ~crc;
}
