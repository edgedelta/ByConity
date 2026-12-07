#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Executors/PipelineExecutor.h>
#include <Processors/IAccumulatingTransform.h>
#include <Processors/ISink.h>
#include <Processors/ISource.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/SourceFromSingleChunk.h>

using namespace DB;

namespace
{

Block makeHeader()
{
    return {ColumnWithTypeAndName(ColumnUInt64::create(), std::make_shared<DataTypeUInt64>(), "x")};
}

Chunk oneRow(UInt64 value)
{
    Columns columns;
    columns.emplace_back(ColumnUInt64::create(1, value));
    return Chunk(std::move(columns), 1);
}

/// Emits rows of 1 until cancelled.
class EndlessSource : public ISource
{
public:
    EndlessSource(CancelReadingKind kind_, std::atomic<size_t> & generated_) : ISource(makeHeader()), kind(kind_), generated(generated_) { }
    String getName() const override { return "EndlessSource"; }
    CancelReadingKind cancelReadingKind() const override { return kind; }

protected:
    Chunk generate() override
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ++generated;
        return oneRow(1);
    }

private:
    CancelReadingKind kind;
    std::atomic<size_t> & generated;
};

/// A finite source that emits one row of 100 only once released.
class GatedSource : public ISource
{
public:
    explicit GatedSource(std::atomic<bool> & release_) : ISource(makeHeader()), release(release_) { }
    String getName() const override { return "GatedSource"; }
    CancelReadingKind cancelReadingKind() const override { return CancelReadingKind::Keep; }

protected:
    Chunk generate() override
    {
        if (done)
            return {};
        while (!release)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        done = true;
        return oneRow(100);
    }

private:
    std::atomic<bool> & release;
    bool done = false;
};

/// Emits the sum of all input rows once its input is finished, like a sort or an aggregation.
class SumTransform : public IAccumulatingTransform
{
public:
    SumTransform() : IAccumulatingTransform(makeHeader(), makeHeader()) { }
    String getName() const override { return "SumTransform"; }

protected:
    void consume(Chunk chunk) override
    {
        const auto & column = chunk.getColumns().at(0);
        for (size_t i = 0; i < chunk.getNumRows(); ++i)
            sum += column->getUInt(i);
    }

    Chunk generate() override
    {
        if (emitted)
            return {};
        emitted = true;
        return oneRow(sum);
    }

private:
    UInt64 sum = 0;
    bool emitted = false;
};

class CollectingSink : public ISink
{
public:
    explicit CollectingSink(std::vector<UInt64> & values_) : ISink(makeHeader()), values(values_) { }
    String getName() const override { return "CollectingSink"; }

protected:
    void consume(Chunk chunk) override
    {
        const auto & column = chunk.getColumns().at(0);
        for (size_t i = 0; i < chunk.getNumRows(); ++i)
            values.push_back(column->getUInt(i));
    }

private:
    std::vector<UInt64> & values;
};

/// Waits until the predicate holds; false after 10 seconds.
template <typename Predicate>
bool waitFor(Predicate predicate)
{
    for (size_t i = 0; i < 10000; ++i)
    {
        if (predicate())
            return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

struct PipelineRun
{
    std::thread thread;
    std::exception_ptr exception;

    void start(PipelineExecutor & executor, size_t num_threads)
    {
        thread = std::thread([this, &executor, num_threads]
        {
            try
            {
                executor.execute(num_threads);
            }
            catch (...)
            {
                exception = std::current_exception();
            }
        });
    }

    void join()
    {
        thread.join();
        if (exception)
            std::rethrow_exception(exception);
    }
};

}

TEST(CancelReading, DownstreamStillEmits)
{
    std::atomic<size_t> generated{0};
    std::vector<UInt64> values;

    auto source = std::make_shared<EndlessSource>(IProcessor::CancelReadingKind::Cancel, generated);
    auto sum = std::make_shared<SumTransform>();
    auto sink = std::make_shared<CollectingSink>(values);
    connect(source->getPort(), sum->getInputPort());
    connect(sum->getOutputPort(), sink->getPort());

    Processors processors{source, sum, sink};
    PipelineExecutor executor(processors);

    PipelineRun run;
    run.start(executor, 2);
    bool started = waitFor([&] { return generated >= 10; });
    bool cut = executor.cancelReading();
    if (!cut)
        executor.cancel();
    run.join();

    ASSERT_TRUE(started) << "source did not produce 10 rows";
    ASSERT_TRUE(cut) << "cancelReading refused a Cancel source";
    EXPECT_FALSE(executor.isCancelled());
    ASSERT_EQ(values.size(), 1u) << "the accumulating transform must emit once after the cut";
    /// At most the chunk generated while the cut landed is dropped.
    EXPECT_GE(values[0] + 1, generated.load());
    EXPECT_LE(values[0], generated.load());
    EXPECT_TRUE(executor.cancelReading()) << "a second call must be a no-op that still reports the cut";
}

TEST(CancelReading, UnsupportedSourceRefuses)
{
    std::atomic<size_t> generated{0};
    std::vector<UInt64> values;

    auto source = std::make_shared<EndlessSource>(IProcessor::CancelReadingKind::Unsupported, generated);
    auto sum = std::make_shared<SumTransform>();
    auto sink = std::make_shared<CollectingSink>(values);
    connect(source->getPort(), sum->getInputPort());
    connect(sum->getOutputPort(), sink->getPort());

    Processors processors{source, sum, sink};
    PipelineExecutor executor(processors);

    PipelineRun run;
    run.start(executor, 2);
    bool started = waitFor([&] { return generated >= 10; });
    bool cut = executor.cancelReading();
    bool cut_again = executor.cancelReading();
    bool source_cancelled = source->isCancelled();
    executor.cancel();
    run.join();

    ASSERT_TRUE(started) << "source did not produce 10 rows";
    EXPECT_FALSE(cut);
    EXPECT_FALSE(cut_again);
    EXPECT_FALSE(source_cancelled) << "a refused cancelReading must cancel nothing";
    EXPECT_TRUE(executor.isCancelled());
    EXPECT_TRUE(values.empty()) << "a full cancel drops the accumulated result, as before";
}

TEST(CancelReading, KeepSourceIsNotCancelled)
{
    std::atomic<size_t> generated{0};
    std::atomic<bool> release{false};
    std::vector<UInt64> values;

    auto endless = std::make_shared<EndlessSource>(IProcessor::CancelReadingKind::Cancel, generated);
    auto gated = std::make_shared<GatedSource>(release);
    auto null_source = std::make_shared<NullSource>(makeHeader());
    auto resize = std::make_shared<ResizeProcessor>(makeHeader(), 3, 1);
    auto sum = std::make_shared<SumTransform>();
    auto sink = std::make_shared<CollectingSink>(values);

    auto input = resize->getInputs().begin();
    connect(endless->getPort(), *input++);
    connect(gated->getPort(), *input++);
    connect(null_source->getPort(), *input);
    connect(resize->getOutputs().front(), sum->getInputPort());
    connect(sum->getOutputPort(), sink->getPort());

    Processors processors{endless, gated, null_source, resize, sum, sink};
    PipelineExecutor executor(processors);

    PipelineRun run;
    run.start(executor, 2);
    bool started = waitFor([&] { return generated >= 10; });
    bool cut = executor.cancelReading();
    release = true;
    if (!cut)
        executor.cancel();
    run.join();

    ASSERT_TRUE(started) << "source did not produce 10 rows";
    ASSERT_TRUE(cut) << "NullSource and Keep sources must not refuse the cut";
    EXPECT_FALSE(gated->isCancelled());
    EXPECT_TRUE(endless->isCancelled());
    ASSERT_EQ(values.size(), 1u);
    /// The gated row of 100 is emitted after the cut, so the Keep source finished on its own.
    EXPECT_GE(values[0], 100 + generated.load() - 1);
    EXPECT_LE(values[0], 100 + generated.load());
}
