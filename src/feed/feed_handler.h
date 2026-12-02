//
// Created by Ayman Geneidy on 07/11/2026.
//

#ifndef LAPTIME_FEED_FEED_HANDLER_H_
#define LAPTIME_FEED_FEED_HANDLER_H_
#include <algorithm>
#include <iterator>
#include <memory>
#include <ostream>
#include <vector>

#include "feed/stream.h"
#include "model/config/feed_handler_config.h"

namespace laptime {
class FeedHandler {
 public:
  explicit FeedHandler(const FeedHandlerConfig& config) {
    std::ranges::transform(
        config.streams, std::back_inserter(streams_),
        [](const auto& c) { return std::make_unique<Stream>(c); });
  }

  void Start() {
    std::ranges::for_each(streams_, &Stream::Start);
  }

  void Stop() {
    std::ranges::for_each(streams_, &Stream::Stop);
  }

  FeedHandler(const FeedHandler&) = delete;
  FeedHandler& operator=(const FeedHandler&) = delete;

  void ReportLatency(std::ostream& out) const {
    out << '\n' << "Per-message latency in µs, steady clock" << '\n';
    for (const auto& stream : streams_) {
      const StreamLatency latency = stream->SummarizeLatency();
      out << '\n';
      PrintLatencyHeader(out, stream->name());
      PrintLatencyRow(out, "  read + TLS (wake → read)", latency.read);
      PrintLatencyRow(out, "  decode (read → t0)", latency.decode);
      PrintLatencyRow(out, "  one message's work (t0 → t1)",
                      latency.message);
      PrintLatencyRow(out, "    parse", latency.parse);
      PrintLatencyRow(out, "    encode", latency.encode);
      PrintLatencyRow(out, "    enqueue", latency.enqueue);
      PrintLatencyRow(out, "  between messages (t1 → next t0)",
                      latency.gap);
      PrintLatencyRow(out, "  total (wake → t1)", latency.total);
      PrintCountRow(out, "  messages ahead in the read", latency.ahead);
    }
    out << '\n'
        << "read + TLS and decode count each socket read once. one message's\n"
        << "work is its own time only, split into parse, encode and enqueue.\n"
        << "total also includes waiting behind earlier messages from the same\n"
        << "read: for each one ahead, its work and the stretch between messages.\n"
        << "messages ahead is a count, not a time.\n";
  }

  ~FeedHandler() { Stop(); }

 private:
  std::vector<std::unique_ptr<Stream>> streams_;
};
}  // namespace laptime

#endif  // LAPTIME_FEED_FEED_HANDLER_H_
