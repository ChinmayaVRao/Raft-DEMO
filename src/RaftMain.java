import raft.FaultController;
import raft.KvStateMachine;
import raft.RaftConfig;
import raft.RaftCore;
import raft.RaftHttpServer;
import raft.RpcTransport;
import raft.TimerPolicy;
import raft.WalStorage;

import java.util.concurrent.CountDownLatch;

/**
 * CLI entry point for a Review-3 Raft KV Store node.
 *
 * Example:
 *   java -cp out RaftMain --id 1 --port 19201 --peers 1:19201,2:19202,3:19203 \
 *        --data data/node1 --policy COMBINED --seed 101
 */
public final class RaftMain {

    private RaftMain() {}

    public static void main(String[] args) {
        RaftConfig config;
        try {
            config = RaftConfig.fromArgs(args);
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid arguments: " + e.getMessage());
            System.err.println("Usage: java -cp out RaftMain --id <id> --port <port> --peers <id:port,...> "
                    + "--data <dir> [--policy STANDARD|A_CANONICAL|ADAPTIVE|BACKOFF|COMBINED] [--seed <seed>]");
            System.exit(2);
            return;
        }

        FaultController faultController = new FaultController(config.seed ^ 0x9E3779B97F4A7C15L);
        WalStorage storage = null;
        RpcTransport transport = null;
        RaftCore core = null;
        RaftHttpServer server = null;

        try {
            storage = new WalStorage(config.dataDir, faultController);
            TimerPolicy timerPolicy = new TimerPolicy(config, config.seed);
            KvStateMachine stateMachine = new KvStateMachine();
            transport = new RpcTransport(config, faultController);
            core = new RaftCore(config, storage, timerPolicy, stateMachine, transport);
            server = new RaftHttpServer(config, core, faultController);

            core.start();
            server.start();

            System.out.println("RAFT_NODE_READY id=" + config.nodeId
                    + " port=" + config.port
                    + " policy=" + config.policy.name()
                    + " seed=" + config.seed
                    + " dataDir=" + config.dataDir.toAbsolutePath());

            CountDownLatch shutdownLatch = new CountDownLatch(1);
            final RaftHttpServer serverRef = server;
            final RaftCore coreRef = core;
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    serverRef.close();
                } catch (Exception ignored) {
                }
                try {
                    coreRef.close();
                } catch (Exception ignored) {
                }
                shutdownLatch.countDown();
            }, "raft-shutdown-n" + config.nodeId));

            shutdownLatch.await();
        } catch (Throwable t) {
            System.err.println("RAFT_NODE_FATAL id=" + config.nodeId + " error=" + t.getMessage());
            t.printStackTrace(System.err);
            if (server != null) {
                try {
                    server.close();
                } catch (Exception ignored) {
                }
            }
            if (core != null) {
                try {
                    core.close();
                } catch (Exception ignored) {
                }
            } else {
                if (transport != null) {
                    try {
                        transport.close();
                    } catch (Exception ignored) {
                    }
                }
                if (storage != null) {
                    try {
                        storage.close();
                    } catch (Exception ignored) {
                    }
                }
            }
            System.exit(1);
        }
    }
}
