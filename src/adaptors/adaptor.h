//
// Created by Ayman Geneidy on 05/11/2026.
//

#ifndef LAPTIME_ADAPTORS_ADAPTOR_H_
#define LAPTIME_ADAPTORS_ADAPTOR_H_

#include <cstddef>
#include <span>
#include <string_view>

#include "model/trade.h"

namespace laptime {

inline constexpr size_t kTradesPerMessageCount = 50;

class Adaptor {
 public:
  virtual ~Adaptor() = default;

  // Returns the trades in `text`: empty if it holds none or is malformed.
  // Never throws.
  virtual std::span<Trade> Parse(std::string_view text,
                                 std::span<Trade> buffer) noexcept = 0;
};

}  // namespace laptime

#endif  // LAPTIME_ADAPTORS_ADAPTOR_H_
