#include <gtest/gtest.h>
#include <Common/config.h>

#if USE_AWS_S3

#include <Storages/StorageS3.h>

using namespace DB;

TEST(S3Coverage, NoCapsExhausted)
{
    S3Coverage c(3, 0, 0, true);
    c.onListed(0, 2, true);
    EXPECT_TRUE(c.tryHandOut(10));
    EXPECT_TRUE(c.tryHandOut(10));
    c.onListed(1, 0, true);
    c.onListed(2, 1, true);
    EXPECT_TRUE(c.tryHandOut(10));
    c.onExhausted();
    c.onFileDone(0, 10);
    c.onFileDone(0, 10);
    c.onFileDone(2, 10);
    c.addSource();
    EXPECT_TRUE(c.onSourceFinished(false, false, false, "q"));
    EXPECT_FALSE(c.onSourceFinished(false, false, false, "q"));
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":3,"complete_prefix":3,"stop_reason":"exhausted","files_read":3,"bytes_read":30,"nonempty":[0,2]})");
}

TEST(S3Coverage, FileCapMidItem)
{
    S3Coverage c(2, 1, 0, true);
    c.onListed(0, 2, true);
    EXPECT_TRUE(c.tryHandOut(10));
    EXPECT_FALSE(c.tryHandOut(10));
    EXPECT_TRUE(c.isCapped());
    EXPECT_FALSE(c.tryHandOut(1));
    c.onFileDone(0, 10);
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":2,"complete_prefix":0,"partial_item":{"index":0,"files_done":1,"files_listed":2,"listing_complete":true},"stop_reason":"file_cap","files_read":1,"bytes_read":10,"nonempty":[0]})");
}

TEST(S3Coverage, ByteCapReadsFirstFile)
{
    S3Coverage c(1, 0, 5, true);
    c.onListed(0, 2, true);
    EXPECT_TRUE(c.tryHandOut(10));
    EXPECT_FALSE(c.tryHandOut(1));
    c.onFileDone(0, 10);
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":1,"complete_prefix":0,"partial_item":{"index":0,"files_done":1,"files_listed":2,"listing_complete":true},"stop_reason":"byte_cap","files_read":1,"bytes_read":10,"nonempty":[0]})");
}

TEST(S3Coverage, ByteCapStopsBeforeExceeding)
{
    S3Coverage c(2, 0, 25, true);
    c.onListed(0, 2, true);
    EXPECT_TRUE(c.tryHandOut(10));
    EXPECT_TRUE(c.tryHandOut(10));
    c.onListed(1, 1, true);
    EXPECT_FALSE(c.tryHandOut(10));
    c.onFileDone(0, 10);
    c.onFileDone(0, 10);
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":2,"complete_prefix":1,"partial_item":{"index":1,"files_done":0,"files_listed":1,"listing_complete":true},"stop_reason":"byte_cap","files_read":2,"bytes_read":20,"nonempty":[0,1]})");
}

TEST(S3Coverage, EmptyItemsAreComplete)
{
    S3Coverage c(3, 0, 0, true);
    c.onListed(0, 0, true);
    c.onListed(1, 1, true);
    c.onUnlisted(1);
    c.onListed(2, 0, true);
    c.onExhausted();
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":3,"complete_prefix":3,"stop_reason":"exhausted","files_read":0,"bytes_read":0,"nonempty":[]})");
}

TEST(S3Coverage, TimeoutCutFileIsNotDone)
{
    S3Coverage c(2, 0, 0, true);
    c.onListed(0, 1, true);
    EXPECT_TRUE(c.tryHandOut(10));
    c.addSource();
    c.addSource();
    EXPECT_FALSE(c.onSourceFinished(true, true, false, "q"));
    EXPECT_TRUE(c.onSourceFinished(true, false, false, "q"));
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":2,"complete_prefix":0,"partial_item":{"index":0,"files_done":0,"files_listed":1,"listing_complete":true},"stop_reason":"timeout","files_read":0,"bytes_read":0,"nonempty":[0]})");
}

TEST(S3Coverage, CancelledOverridesCap)
{
    S3Coverage c(1, 1, 0, true);
    c.onListed(0, 2, true);
    EXPECT_TRUE(c.tryHandOut(10));
    EXPECT_FALSE(c.tryHandOut(10));
    c.addSource();
    EXPECT_TRUE(c.onSourceFinished(true, false, false, "q"));
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":1,"complete_prefix":0,"partial_item":{"index":0,"files_done":0,"files_listed":2,"listing_complete":true},"stop_reason":"cancelled","files_read":0,"bytes_read":0,"nonempty":[0]})");
}

TEST(S3Coverage, FileCapAtItemBoundaryStopsListing)
{
    S3Coverage c(2, 2, 0, true);
    EXPECT_FALSE(c.isCapped());
    c.onListed(0, 2, true);
    EXPECT_TRUE(c.tryHandOut(10));
    EXPECT_TRUE(c.tryHandOut(10));
    EXPECT_TRUE(c.isCapped());
    c.onFileDone(0, 10);
    c.onFileDone(0, 10);
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":2,"complete_prefix":1,"partial_item":{"index":1,"files_done":0,"files_listed":0,"listing_complete":false},"stop_reason":"file_cap","files_read":2,"bytes_read":20,"nonempty":[0]})");
}

TEST(S3Coverage, DownstreamStopIsLimit)
{
    S3Coverage c(2, 0, 0, true);
    c.onListed(0, 2, true);
    EXPECT_TRUE(c.tryHandOut(10));
    c.addSource();
    c.addSource();
    EXPECT_FALSE(c.onSourceFinished(false, false, true, "q"));
    EXPECT_TRUE(c.onSourceFinished(false, false, false, "q"));
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":2,"complete_prefix":0,"partial_item":{"index":0,"files_done":0,"files_listed":2,"listing_complete":true},"stop_reason":"limit","files_read":0,"bytes_read":0,"nonempty":[0]})");
}

TEST(S3Coverage, NoReportLogsNothing)
{
    S3Coverage c(1, 0, 0, false);
    c.onListed(0, 0, true);
    c.onExhausted();
    c.addSource();
    EXPECT_FALSE(c.onSourceFinished(false, false, false, "q"));
}

TEST(S3Coverage, UnfinishedListingIsFlagged)
{
    S3Coverage c(2, 0, 0, true);
    c.onListed(0, 1000, false);
    EXPECT_EQ(
        c.toJSON("q\"x"),
        R"({"query_id":"q\"x","items_total":2,"complete_prefix":0,"partial_item":{"index":0,"files_done":0,"files_listed":1000,"listing_complete":false},"stop_reason":"cancelled","files_read":0,"bytes_read":0,"nonempty":[0]})");
}

TEST(S3Coverage, NonemptyMixedItems)
{
    S3Coverage c(5, 0, 0, true);
    c.onListed(0, 0, true);
    c.onListed(1, 2, true);
    c.onListed(2, 0, true);
    c.onListed(3, 1, false);
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":5,"complete_prefix":1,"partial_item":{"index":1,"files_done":0,"files_listed":2,"listing_complete":true},"stop_reason":"cancelled","files_read":0,"bytes_read":0,"nonempty":[1,3]})");
}

TEST(S3Coverage, NonemptyNone)
{
    S3Coverage c(2, 0, 0, true);
    c.onListed(0, 0, true);
    c.onListed(1, 0, true);
    c.onExhausted();
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":2,"complete_prefix":2,"stop_reason":"exhausted","files_read":0,"bytes_read":0,"nonempty":[]})");
}

TEST(S3Coverage, NonemptySkipsItemsUnlistedAfterCap)
{
    S3Coverage c(3, 2, 0, true);
    c.onListed(0, 1, true);
    EXPECT_TRUE(c.tryHandOut(10));
    c.onListed(1, 1, true);
    EXPECT_TRUE(c.tryHandOut(10));
    EXPECT_TRUE(c.isCapped());
    c.onFileDone(0, 10);
    c.onFileDone(1, 10);
    EXPECT_EQ(
        c.toJSON("q"),
        R"({"query_id":"q","items_total":3,"complete_prefix":2,"partial_item":{"index":2,"files_done":0,"files_listed":0,"listing_complete":false},"stop_reason":"file_cap","files_read":2,"bytes_read":20,"nonempty":[0,1]})");
}

#endif
