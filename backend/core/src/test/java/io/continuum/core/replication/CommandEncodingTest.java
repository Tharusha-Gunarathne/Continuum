package io.continuum.core.replication;

import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.Noop;
import io.continuum.protocol.v1.SubmitJob;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CommandEncodingTest {

    @Test
    void commandIsTheSameAfterEncodeAndDecode() throws Exception {
        Command submit = Command.newBuilder()
                .setSubmitJob(SubmitJob.newBuilder()
                        .setRequestId("request-1")
                        .setJobId("job-1")
                        .setType("hash")
                        .setPayload("hello")
                        .setSubmittedAtMillis(1_000))
                .build();
        assertEquals(submit, Command.parseFrom(submit.toByteArray()));
    }

    @Test
    void noopKeepsItsKind() throws Exception {
        Command noop = Command.newBuilder().setNoop(Noop.getDefaultInstance()).build();
        assertEquals(Command.KindCase.NOOP, Command.parseFrom(noop.toByteArray()).getKindCase());
    }
}
