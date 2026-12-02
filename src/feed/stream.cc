//
// Created by Ayman Geneidy on 06/11/2026.
//

#include "feed/stream.h"

#include <iostream>
#include <vector>

#include "common/clock.h"

namespace laptime {

void Stream::Start() {
  stopped_ = false;
  source_->Start();
}

void Stream::Stop() {
  if (stopped_) return;  // FeedHandler and ~Stream() both call Stop()
  stopped_ = true;
  source_->Stop();
  sink_->Flush();
}

StreamLatency Stream::SummarizeLatency() const {
  return {
      .read = read_recorder_.GetSummary(),
      .decode = decode_recorder_.GetSummary(),
      .message = message_recorder_.GetSummary(),
      .parse = parse_recorder_.GetSummary(),
      .encode = encode_recorder_.GetSummary(),
      .enqueue = enqueue_recorder_.GetSummary(),
      .total = total_recorder_.GetSummary(),
      .gap = gap_recorder_.GetSummary(),
      .ahead = ahead_recorder_.GetSummary(),
  };
}

Stream::~Stream() { Stop(); }

void Stream::OnMessage(const std::string_view str, const MessageTimes& times) {
  MessageTimes stamped = times;
  stamped.start_ns = SteadyNanos();
  // Messages from the same socket read share its times, so only the first
  // one's read and decode are its own.
  const bool first_in_read = times.read_ns != last_read_ns_;
  last_read_ns_ = times.read_ns;
  if (first_in_read) {
    ahead_in_read_ = 0;
    last_end_ns_ = 0;  // no earlier message in this read yet
  }
  const std::vector<Trade> trades = adaptor_->Parse(str);
  const int64_t parsed = SteadyNanos();
  int64_t encode_ns = 0;
  int64_t lap = parsed;  // when the previous step ended
  for (const Trade& trade : trades) {
    const std::string_view json = encoder_(trade, buffer_);
    const int64_t encoded = SteadyNanos();
    encode_ns += encoded - lap;
    lap = encoded;
    if (json.empty()) {
      std::cerr << "can't encode trade " << trade.trade_id << '\n';
      continue;
    }
    sink_->Publish(trade.symbol, json, stamped);
    lap = SteadyNanos();
  }
  // Messages with no trades (other events, bad JSON) would skew the numbers.
  if (trades.empty()) return;
  const int64_t end = lap;  // t1: the last step of the last trade
  message_recorder_.RecordSample(end - stamped.start_ns);
  parse_recorder_.RecordSample(parsed - stamped.start_ns);
  encode_recorder_.RecordSample(encode_ns);
  enqueue_recorder_.RecordSample(end - parsed - encode_ns);
  // Sources that can't tell when the bytes arrived leave wake_ns at 0.
  if (times.wake_ns == 0) return;
  total_recorder_.RecordSample(end - times.wake_ns);
  ahead_recorder_.RecordSample(ahead_in_read_++);
  if (first_in_read) {
    read_recorder_.RecordSample(times.read_ns - times.wake_ns);
    decode_recorder_.RecordSample(stamped.start_ns - times.read_ns);
  } else if (last_end_ns_ != 0) {
    // The previous message of this read ended at last_end_ns_.
    gap_recorder_.RecordSample(stamped.start_ns - last_end_ns_);
  }
  last_end_ns_ = end;
}

}  // namespace laptime
