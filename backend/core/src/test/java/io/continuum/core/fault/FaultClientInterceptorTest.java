
package io.continuum.core.fault;

import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FaultClientInterceptorTest {

    private static final MethodDescriptor.Marshaller<String> STRING_MARSHALLER =
            new MethodDescriptor.Marshaller<>() {

                @Override
                public InputStream stream(String value) {
                    return new ByteArrayInputStream(
                            value.getBytes(StandardCharsets.UTF_8)
                    );
                }

                @Override
                public String parse(InputStream input) {
                    try {
                        return new String(
                                input.readAllBytes(),
                                StandardCharsets.UTF_8
                        );
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            };

    private static final MethodDescriptor<String, String> METHOD =
            MethodDescriptor.<String, String>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("test.Service/Test")
                    .setRequestMarshaller(STRING_MARSHALLER)
                    .setResponseMarshaller(STRING_MARSHALLER)
                    .build();

    @Test
    void blockedCallFailsAndHealAllowsCall() throws Exception {

        String serverName = InProcessServerBuilder.generateName();

        Server server = InProcessServerBuilder
                .forName(serverName)
                .directExecutor()
                .addService(
                        ServerServiceDefinition.builder("test.Service")
                                .addMethod(
                                        METHOD,
                                        ServerCalls.asyncUnaryCall(
                                                (String request,
                                                 StreamObserver<String> observer) -> {
                                                    observer.onNext("success");
                                                    observer.onCompleted();
                                                }
                                        )
                                )
                                .build()
                )
                .build()
                .start();

        FaultFilter filter = new FaultFilter();

        ManagedChannel channel = InProcessChannelBuilder
                .forName(serverName)
                .directExecutor()
                .intercept(new FaultClientInterceptor(filter, "worker-2"))
                .build();

        try {
            // Block worker-2
            filter.block(java.util.Set.of("worker-2"));

            // Blocked call should fail with UNAVAILABLE
            StatusRuntimeException exception = assertThrows(
                    StatusRuntimeException.class,
                    () -> ClientCalls.blockingUnaryCall(
                            channel,
                            METHOD,
                            CallOptions.DEFAULT,
                            "hello"
                    )
            );

            assertEquals(
                    Status.Code.UNAVAILABLE,
                    exception.getStatus().getCode()
            );

            assertEquals(
                    "blocked by FaultFilter",
                    exception.getStatus().getDescription()
            );

            // Heal all blocked peers
            filter.heal();

            // Call should succeed after healing
            String response = ClientCalls.blockingUnaryCall(
                    channel,
                    METHOD,
                    CallOptions.DEFAULT,
                    "hello"
            );

            assertEquals("success", response);

        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }
}
