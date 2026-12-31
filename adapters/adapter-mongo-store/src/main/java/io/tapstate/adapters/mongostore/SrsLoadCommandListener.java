package io.tapstate.adapters.mongostore;

import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.tapstate.spi.store.SrsLoadCommands;
import org.bson.BsonDocument;

/**
 * Benchmark only: reports the commands an SRS ring read back sends to {@link SrsLoadCommands}. The synchronous
 * driver raises these events on the calling thread, which is where the read back's scope is open.
 */
final class SrsLoadCommandListener implements CommandListener {

    @Override
    public void commandStarted(CommandStartedEvent event) {
        if (!SrsLoadCommands.observing()) return;
        BsonDocument command = event.getCommand();
        String transaction = command.containsKey("txnNumber")
                ? command.get("lsid") + "/" + command.get("txnNumber") : null;
        SrsLoadCommands.started(event.getCommandName(), transaction);
    }

    @Override
    public void commandFailed(CommandFailedEvent event) {
        SrsLoadCommands.failed(event.getCommandName());
    }
}
