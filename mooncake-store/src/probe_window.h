#pragma once

#include <cstddef>
#include <initializer_list>

namespace mooncake::detail {

// Scan from right to left. A miss invalidates every overlapping window
// containing it. Resume at the nearest aligned end before the miss.
// A lease recheck also runs backwards so a failed attempt never needs to
// grant a second lease to any of the positions it already visited.
template <typename Check>
size_t LastReadableWindowEnd(size_t count, size_t width, size_t stride,
                             Check check) {
    if (!width || !stride) return 0;
    size_t end = count;
    size_t checked_begin = count;
    while (end >= width) {
        const size_t begin = end - width;
        size_t cursor = end;
        for (bool lease : {false, true}) {
            // Reuse the still-relevant prefix if a lease recheck failed.
            cursor = !lease && checked_begin < end ? checked_begin : end;
            while (cursor > begin && check(cursor - 1, lease)) {
                --cursor;
            }
            if (!lease) checked_begin = cursor;
            if (cursor != begin) break;
        }
        if (cursor == begin) return end;
        const size_t before = cursor - 1;
        const size_t remainder = (count - before) % stride;
        const size_t skip = remainder == 0 ? 0 : stride - remainder;
        if (skip > before) break;
        end = before - skip;
    }
    return 0;
}

}  // namespace mooncake::detail
