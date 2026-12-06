#include "adaptors/binance/binance_adaptor.h"

#include <gtest/gtest.h>

#include <array>
#include <span>

#include "model/trade.h"

namespace laptime {
namespace {

TEST(BinanceAdaptorTest, ParsesOneTrade) {
  // Set up
  BinanceAdaptor binance;
  Adaptor& adaptor = binance;
  std::array<Trade, 1> buffer;

  // Call
  const std::span<Trade> trades = adaptor.Parse(
      R"({"e":"trade","E":1794421332865047,"s":"BTCUSDT","t":6840783756,)"
      R"("p":"74496.01000000","q":"0.00007000","T":1794421332865046,)"
      R"("m":false,"M":true})",
      buffer);

  // Check
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].exchange, "binance");
  EXPECT_EQ(trades[0].symbol, "BTCUSDT");
  EXPECT_EQ(trades[0].trade_id, 6840783756);
  EXPECT_DOUBLE_EQ(trades[0].price, 74496.01);
  EXPECT_DOUBLE_EQ(trades[0].quantity, 0.00007);
  EXPECT_EQ(trades[0].taker_side, Side::kBuy);
  EXPECT_EQ(trades[0].trade_time_us, 1794421332865046);
  EXPECT_EQ(trades[0].event_time_us, 1794421332865047);
}

}  // namespace
}  // namespace laptime