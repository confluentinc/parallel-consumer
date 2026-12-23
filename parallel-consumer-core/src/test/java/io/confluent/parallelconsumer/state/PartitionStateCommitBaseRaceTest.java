package io.confluent.parallelconsumer.state;

/*-
 * Copyright (C) 2020-2024 Confluent, Inc.
 */

import io.confluent.parallelconsumer.internal.PCModuleTestEnv;
import io.confluent.parallelconsumer.offsets.OffsetMapCodecManager;
import io.confluent.parallelconsumer.offsets.OffsetMapCodecManager.HighestOffsetAndIncompletes;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.TreeSet;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;

/**
 * Reproduces a race in {@link PartitionState#createOffsetAndMetadata()}: the encoding base and the committed offset are
 * read separately via {@link PartitionState#getOffsetToCommit()}. If the lowest incomplete offset completes in between
 * (e.g. the control thread completing work while the poll thread commits during onPartitionsRevoked), the payload is
 * decoded against a different base than it was encoded with, shifting it forward - and offsets that were never
 * processed are treated as completed by the next owner of the partition.
 */
class PartitionStateCommitBaseRaceTest {

    ModelUtils mu = new ModelUtils(new PCModuleTestEnv());

    TopicPartition tp = new TopicPartition("topic", 0);

    @Test
    void lowestIncompleteCompletingMidCommitMustNotSkipOffsets() throws Exception {
        // incompletes {10, 15}, highest succeeded 20 (out of order completion, as with KEY ordering)
        var offsetData = new HighestOffsetAndIncompletes(Optional.of(20L), new TreeSet<>(java.util.List.of(10L, 15L)));

        var state = new PartitionState<String, String>(0, mu.getModule(), tp, offsetData) {
            int calls = 0;

            @Override
            protected long getOffsetToCommit() {
                calls++;
                if (calls == 2) {
                    // simulate the control thread completing offset 10 after encoding, before the offset is read again
                    onSuccess(10L);
                }
                return super.getOffsetToCommit();
            }
        };

        OffsetAndMetadata committed = state.createOffsetAndMetadata();

        // what the next owner of the partition would load on assignment
        HighestOffsetAndIncompletes decoded = OffsetMapCodecManager.deserialiseIncompleteOffsetMapFromBase64(committed.offset(), committed.metadata());
        var nextOwner = new PartitionState<String, String>(1, mu.getModule(), tp, decoded);

        // offsets 21..25 were never processed - they must not be considered complete
        for (long offset = 21; offset <= 25; offset++) {
            var rec = new ConsumerRecord<>(tp.topic(), tp.partition(), offset, "k", "v");
            assertWithMessage("offset %s skipped - committed: %s, decoded: %s", offset, committed, decoded)
                    .that(nextOwner.isRecordPreviouslyCompleted(rec))
                    .isFalse();
        }
        // offset 15 is still incomplete
        assertThat(decoded.getIncompleteOffsets()).contains(15L);
    }
}
