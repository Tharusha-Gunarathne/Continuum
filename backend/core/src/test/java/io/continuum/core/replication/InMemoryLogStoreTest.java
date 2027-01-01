package io.continuum.core.replication;

class InMemoryLogStoreTest extends LogStoreContract {

    @Override
    LogStore createLog() {
        return new InMemoryLogStore();
    }
}
