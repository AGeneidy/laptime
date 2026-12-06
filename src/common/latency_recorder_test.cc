#include "common/latency_recorder.h"

#include <gtest/gtest.h>

#include <cstdint>

namespace laptime {
namespace {

TEST(LatencyRecorderTest, SummarizesOneToAHundred) {
  LatencyRecorder recorder;
  // Recorded from high to low, so the summary has to sort them.
  for (int64_t sample = 100; sample >= 1; --sample) {
    recorder.RecordSample(sample);
  }

  const LatencySummary summary = recorder.GetSummary();

  EXPECT_EQ(summary.sample_size, 100u);
  EXPECT_EQ(summary.dropped, 0);
  EXPECT_EQ(summary.min, 1);
  EXPECT_EQ(summary.p50, 50);
  EXPECT_EQ(summary.p90, 90);
  EXPECT_EQ(summary.p95, 95);
  EXPECT_EQ(summary.p99, 99);
  EXPECT_EQ(summary.max, 100);
}

TEST(LatencyRecorderTest, OneSampleIsEveryPercentile) {
  LatencyRecorder recorder;
  recorder.RecordSample(7);

  const LatencySummary summary = recorder.GetSummary();

  EXPECT_EQ(summary.sample_size, 1u);
  EXPECT_EQ(summary.min, 7);
  EXPECT_EQ(summary.p50, 7);
  EXPECT_EQ(summary.p99, 7);
  EXPECT_EQ(summary.max, 7);
}

TEST(LatencyRecorderTest, SummaryIsAllZerosWithoutSamples) {
  const LatencySummary summary = LatencyRecorder().GetSummary();

  EXPECT_EQ(summary.sample_size, 0u);
  EXPECT_EQ(summary.dropped, 0);
  EXPECT_EQ(summary.min, 0);
  EXPECT_EQ(summary.max, 0);
}

TEST(LatencyRecorderTest, CountsSamplesThatArriveWhenFull) {
  LatencyRecorder recorder(3);
  for (const int64_t sample : {10, 20, 30, 40, 50}) {
    recorder.RecordSample(sample);
  }

  const LatencySummary summary = recorder.GetSummary();

  EXPECT_EQ(summary.sample_size, 3u);
  EXPECT_EQ(summary.dropped, 2);
  EXPECT_EQ(summary.max, 30);  // 40 and 50 were not recorded
}

}  // namespace
}  // namespace laptime
