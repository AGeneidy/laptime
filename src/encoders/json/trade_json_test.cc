#include "encoders/json/trade_json.h"

#include <gtest/gtest.h>

#include <array>
#include <string_view>

#include "encoders/encoder.h"
#include "model/trade.h"

namespace laptime {
namespace {

// Every field has a different value, so a swapped pair would show up.
Trade SampleTrade() {
  return {.exchange = "binance",
          .symbol = "BTCUSDT",
          .trade_id = 42,
          .price = 74496.01,
          .quantity = 0.5,
          .taker_side = Side::kSell,
          .trade_time_us = 1794421332865046,
          .event_time_us = 1794421332865047};
}

constexpr std::string_view kSampleTradeJson =
    R"({"exchange":"binance","symbol":"BTCUSDT","trade_id":42,)"
    R"("price":74496.01,"quantity":0.5,"taker_side":"sell",)"
    R"("trade_time_us":1794421332865046,"event_time_us":1794421332865047})";

TEST(ToJsonWithFormatTest, EncodesEveryField) {
  std::array<char, kEncodeBufferBytes> buffer;

  EXPECT_EQ(ToJsonWithFormat(SampleTrade(), buffer), kSampleTradeJson);
}

TEST(ToJsonWithFormatTest, EncodesBuySide) {
  Trade trade = SampleTrade();
  trade.taker_side = Side::kBuy;
  std::array<char, kEncodeBufferBytes> buffer;

  const std::string_view json = ToJsonWithFormat(trade, buffer);

  EXPECT_NE(json.find(R"("taker_side":"buy")"), std::string_view::npos) << json;
}

TEST(ToJsonWithFormatTest, FillsABufferOfExactlyTheRightSize) {
  std::array<char, kSampleTradeJson.size()> buffer;

  EXPECT_EQ(ToJsonWithFormat(SampleTrade(), buffer), kSampleTradeJson);
}

TEST(ToJsonWithFormatTest, ReturnsEmptyWhenTheBufferIsOneByteShort) {
  std::array<char, kSampleTradeJson.size() - 1> buffer;

  EXPECT_TRUE(ToJsonWithFormat(SampleTrade(), buffer).empty());
}

TEST(ToJsonTest, MatchesToJsonWithFormat) {
  std::array<char, kEncodeBufferBytes> tree_buffer;
  std::array<char, kEncodeBufferBytes> format_buffer;

  EXPECT_EQ(ToJson(SampleTrade(), tree_buffer),
            ToJsonWithFormat(SampleTrade(), format_buffer));
}

TEST(ToJsonTest, ReturnsEmptyWhenTheBufferIsOneByteShort) {
  std::array<char, kSampleTradeJson.size() - 1> buffer;

  EXPECT_TRUE(ToJson(SampleTrade(), buffer).empty());
}

}  // namespace
}  // namespace laptime
