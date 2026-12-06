// Parse and encode together, as Stream runs them for each message: one Binance
// message in, the exact JSON that goes to the sink out.

#include <gtest/gtest.h>

#include <array>
#include <span>
#include <string_view>

#include "adaptors/binance/binance_adaptor.h"
#include "encoders/encoder.h"
#include "encoders/json/trade_json.h"
#include "model/trade.h"

namespace laptime {
namespace {

TEST(ParseAndEncodeTest, BinanceTradeBecomesNormalizedJson) {
  BinanceAdaptor binance;
  Adaptor& adaptor = binance;
  std::array<Trade, 1> trade_buffer;
  std::array<char, kEncodeBufferBytes> json_buffer;

  const std::span<Trade> trades = adaptor.Parse(
      R"({"e":"trade","E":1794421332865047,"s":"BTCUSDT","t":6840783756,)"
      R"("p":"74496.01000000","q":"0.00007000","T":1794421332865046,)"
      R"("m":false,"M":true})",
      trade_buffer);
  ASSERT_EQ(trades.size(), 1u);
  const std::string_view json = ToJsonWithFormat(trades[0], json_buffer);

  EXPECT_EQ(
      json,
      R"({"exchange":"binance","symbol":"BTCUSDT","trade_id":6840783756,)"
      R"("price":74496.01,"quantity":7e-05,"taker_side":"buy",)"
      R"("trade_time_us":1794421332865046,"event_time_us":1794421332865047})");
}

}  // namespace
}  // namespace laptime
