package ui;

import javax.imageio.ImageIO;
import javax.swing.*;
import javax.swing.border.CompoundBorder;
import javax.swing.border.EmptyBorder;
import javax.swing.border.LineBorder;
import javax.swing.table.DefaultTableCellRenderer;
import javax.swing.table.DefaultTableModel;
import javax.swing.table.JTableHeader;
import java.awt.*;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.awt.geom.RoundRectangle2D;
import java.awt.image.BufferedImage;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Review 3 Interactive Raft Observatory (Pure Java 25 Swing, zero external JARs).
 * Spawns and monitors real RaftMain processes on 127.0.0.1:19201-19205,
 * visualizes 3- or 5-node cluster topology, Adaptive/Backoff telemetry (D, f),
 * provides an interactive linearizable KV client console, live fault injection,
 * and an Automated Review 3 Demonstration sequence.
 */
@SuppressWarnings("serial")
public final class RaftObservatory extends JFrame {

    // --- Observatory Dark Theme Palette (matching Review 2 RaftDashboard) ---
    static final Color BG = new Color(14, 20, 34);
    static final Color PANEL = new Color(23, 33, 51);
    static final Color CARD_BG = new Color(18, 27, 44);
    static final Color INPUT_BG = new Color(13, 20, 33);
    static final Color BORDER = new Color(42, 58, 84);
    static final Color TEXT = new Color(232, 239, 249);
    static final Color MUTED = new Color(149, 167, 192);
    static final Color GREEN = new Color(65, 216, 167);
    static final Color BLUE = new Color(94, 166, 255);
    static final Color AMBER = new Color(255, 194, 92);
    static final Color RED = new Color(255, 114, 126);
    static final Color PURPLE = new Color(179, 136, 255);
    static final Color BTN_DARK = new Color(33, 46, 70);
    static final Color LINK_IDLE = new Color(53, 68, 89);
    static final Color LINK_OFFLINE = new Color(32, 43, 62);

    static final int BASE_PORT = 19200;
    static final int MAX_NODES = 5;
    static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    static final String[] POLICIES = {"STANDARD", "ADAPTIVE", "BACKOFF", "COMBINED"};

    // --- Runtime & Workspace State ---
    private final Path rootDir;
    private final Path dataRoot;
    private final Path logsDir;
    private final HttpClient httpClient;
    private final ScheduledExecutorService poller;
    private final ExecutorService actionExecutor;
    private final AtomicBoolean pollInFlight = new AtomicBoolean(false);
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private final AtomicBoolean demoRunning = new AtomicBoolean(false);
    private final AtomicLong clientSeq = new AtomicLong(1);
    private final String clientId;

    // --- Cluster Process & Fault State ---
    private volatile int clusterSize = 3;
    private volatile String activePolicy = "COMBINED";
    private volatile boolean clusterActive = false;
    private final ConcurrentHashMap<Integer, Process> nodeProcesses = new ConcurrentHashMap<>();
    private final NodeState[] nodes = new NodeState[MAX_NODES + 1];
    private final ConcurrentHashMap<Integer, Set<Integer>> dropPeersByNode = new ConcurrentHashMap<>();
    private volatile boolean jitterEnabled = false;
    private volatile boolean stallEnabled = false;

    // --- UI Components ---
    private final JComboBox<String> sizeCombo = new JComboBox<>(new String[]{"3 Nodes", "5 Nodes"});
    private final JComboBox<String> policyCombo = new JComboBox<>(POLICIES);
    private final JButton startClusterBtn = styledButton("Start Cluster", new Color(27, 94, 77), GREEN);
    private final JButton stopClusterBtn = styledButton("Stop Cluster", new Color(92, 37, 47), RED);
    private final JButton resetDataBtn = styledButton("Reset Clean Data", BTN_DARK, TEXT);
    private final JButton autoDemoBtn = styledButton("Automated Review 3 Demo", new Color(42, 68, 122), BLUE);

    private final JLabel statusBanner = new JLabel("READY  •  Select cluster size & policy, then click Start Cluster or Automated Review 3 Demo.");
    private final JLabel[] demoStepBadges = new JLabel[6];
    private static final String[] DEMO_STEP_NAMES = {
            "1 PUT/GET", "2 Kill Leader", "3 Survive", "4 Rejoin", "5 Partition", "6 Heal/Converge"
    };

    private final TopologyCanvas topologyCanvas = new TopologyCanvas();

    // KV Console
    private final JTextField keyField = styledTextField("demo_key");
    private final JTextField valueField = styledTextField("raft_v1");
    private final JButton putBtn = styledButton("PUT", new Color(27, 94, 77), GREEN);
    private final JButton getBtn = styledButton("GET", new Color(34, 66, 112), BLUE);
    private final JButton deleteBtn = styledButton("DELETE", new Color(92, 37, 47), RED);
    private final JTextArea kvResultArea = new JTextArea(4, 28);

    // Fault Injection Panel
    private final JButton partitionLeaderBtn = styledButton("Partition Leader", new Color(102, 54, 30), AMBER);
    private final JButton healPartitionsBtn = styledButton("Heal All Partitions", new Color(27, 94, 77), GREEN);
    private final JToggleButton jitterToggle = styledToggleButton("Jitter/Loss (80±60ms, 10%)");
    private final JToggleButton stallToggle = styledToggleButton("Storage Stall (120ms)");
    private final JPanel nodeControlRows = new JPanel();
    private final NodeControlRow[] controlRows = new NodeControlRow[MAX_NODES + 1];

    // Timeline & KV Table
    private final JTextArea eventLog = new JTextArea();
    private final JLabel kvTableHeader = new JLabel("No active leader");
    private final DefaultTableModel kvTableModel = new DefaultTableModel(new Object[]{"Key", "Value"}, 0) {
        @Override
        public boolean isCellEditable(int row, int column) {
            return false;
        }
    };
    private final JTable kvTable = new JTable(kvTableModel);

    // --- Inner Data Model ---
    static final class NodeState {
        final int id;
        final int port;
        volatile boolean processRunning = false;
        volatile boolean reachable = false;
        volatile String role = "OFFLINE";
        volatile int term = 0;
        volatile int leaderId = -1;
        volatile int votedFor = -1;
        volatile int commitIndex = 0;
        volatile int lastApplied = 0;
        volatile int logLength = 0;
        volatile int lastLogTerm = 0;
        volatile String policy = "-";
        volatile double estimateDMs = 0.0;
        volatile double muMs = 0.0;
        volatile double devMs = 0.0;
        volatile int sampleCount = 0;
        volatile int failureStreak = 0;
        volatile int electionAttempts = 0;
        volatile int failedRounds = 0;
        volatile long walSyncCount = 0;
        volatile double walAvgSyncMs = 0.0;
        volatile int kvSize = 0;

        NodeState(int id) {
            this.id = id;
            this.port = BASE_PORT + id;
        }

        void markOffline() {
            reachable = false;
            role = "OFFLINE";
            leaderId = -1;
        }

        void reset() {
            processRunning = false;
            reachable = false;
            role = "OFFLINE";
            term = 0;
            leaderId = -1;
            votedFor = -1;
            commitIndex = 0;
            lastApplied = 0;
            logLength = 0;
            lastLogTerm = 0;
            policy = "-";
            estimateDMs = 0.0;
            muMs = 0.0;
            devMs = 0.0;
            sampleCount = 0;
            failureStreak = 0;
            electionAttempts = 0;
            failedRounds = 0;
            walSyncCount = 0;
            walAvgSyncMs = 0.0;
            kvSize = 0;
        }
    }

    static final class KvResponse {
        final int statusCode;
        final boolean ok;
        final String op;
        final String key;
        final String value;
        final boolean found;
        final boolean existed;
        final int index;
        final int term;
        final int leaderId;
        final int leaderPort;
        final boolean cached;
        final String error;
        final double latencyMs;
        final String rawBody;

        KvResponse(int statusCode, boolean ok, String op, String key, String value, boolean found,
                   boolean existed, int index, int term, int leaderId, int leaderPort,
                   boolean cached, String error, double latencyMs, String rawBody) {
            this.statusCode = statusCode;
            this.ok = ok;
            this.op = op;
            this.key = key;
            this.value = value;
            this.found = found;
            this.existed = existed;
            this.index = index;
            this.term = term;
            this.leaderId = leaderId;
            this.leaderPort = leaderPort;
            this.cached = cached;
            this.error = error;
            this.latencyMs = latencyMs;
            this.rawBody = rawBody;
        }
    }

    @SuppressWarnings("serial")
    final class NodeControlRow extends JPanel {
        final int nodeId;
        final JLabel dot = new JLabel("●");
        final JLabel nameLabel;
        final JLabel roleLabel = new JLabel("OFFLINE");
        final JButton killBtn = styledSmallButton("Kill", new Color(92, 37, 47), RED);
        final JButton restartBtn = styledSmallButton("Restart", new Color(27, 94, 77), GREEN);

        NodeControlRow(int id) {
            this.nodeId = id;
            setLayout(new BorderLayout(8, 0));
            setBackground(CARD_BG);
            setBorder(new CompoundBorder(new LineBorder(BORDER, 1, true), new EmptyBorder(5, 8, 5, 8)));

            JPanel left = transparentPanel(new FlowLayout(FlowLayout.LEFT, 6, 0));
            dot.setForeground(MUTED);
            dot.setFont(new Font("SansSerif", Font.BOLD, 12));
            nameLabel = new JLabel(String.format("N%d :%d", id, BASE_PORT + id));
            nameLabel.setForeground(TEXT);
            nameLabel.setFont(new Font("Monospaced", Font.BOLD, 12));
            roleLabel.setForeground(MUTED);
            roleLabel.setFont(new Font("SansSerif", Font.BOLD, 11));
            left.add(dot);
            left.add(nameLabel);
            left.add(roleLabel);

            JPanel right = transparentPanel(new FlowLayout(FlowLayout.RIGHT, 5, 0));
            right.add(killBtn);
            right.add(restartBtn);

            add(left, BorderLayout.WEST);
            add(right, BorderLayout.EAST);

            killBtn.addActionListener(e -> runAsync(() -> killSingleNode(nodeId)));
            restartBtn.addActionListener(e -> runAsync(() -> restartSingleNode(nodeId)));
        }

        void refresh(NodeState st, boolean busyDemo) {
            Color c = roleColor(st.role);
            dot.setForeground(c);
            roleLabel.setText(st.role);
            roleLabel.setForeground(c);
            boolean alive = st.processRunning;
            killBtn.setEnabled(clusterActive && alive && !busyDemo);
            restartBtn.setEnabled(clusterActive && !alive && !busyDemo);
        }
    }

    // --- Constructor ---
    public RaftObservatory(Path rootDir) {
        super("Raft Observatory  |  Review 3 Fault-Tolerant KV Store");
        this.rootDir = rootDir.toAbsolutePath().normalize();
        this.dataRoot = this.rootDir.resolve("data").resolve("observatory");
        this.logsDir = this.dataRoot.resolve("logs");
        this.clientId = "obs-" + Long.toHexString(System.currentTimeMillis() & 0xFFFFFL);

        for (int i = 1; i <= MAX_NODES; i++) {
            nodes[i] = new NodeState(i);
            dropPeersByNode.put(i, ConcurrentHashMap.newKeySet());
        }

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(600))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();

        this.poller = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "observatory-poller");
            t.setDaemon(true);
            return t;
        });

        this.actionExecutor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "observatory-worker");
            t.setDaemon(true);
            return t;
        });

        Runtime.getRuntime().addShutdownHook(new Thread(this::emergencyCleanupAllNodes, "observatory-shutdown"));

        buildUi();
        wireEvents();
        rebuildNodeControlRows();
        updateControlStates();

        poller.scheduleAtFixedRate(this::pollClusterTick, 300, 260, TimeUnit.MILLISECONDS);
        logEvent("Observatory ready. Workspace: " + this.rootDir);
    }

    // --- UI Construction ---
    private void buildUi() {
        setDefaultCloseOperation(DO_NOTHING_ON_CLOSE);
        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosing(WindowEvent e) {
                shutdownAndExit();
            }
        });

        JPanel root = new JPanel(new BorderLayout(0, 12));
        root.setBackground(BG);
        root.setBorder(new EmptyBorder(14, 18, 14, 18));
        setContentPane(root);

        // 1. Header + Cluster Controls + Status Ribbon
        JPanel northWrap = transparentPanel(new BorderLayout(0, 10));
        northWrap.add(buildHeaderBar(), BorderLayout.NORTH);
        northWrap.add(buildStatusRibbon(), BorderLayout.SOUTH);
        root.add(northWrap, BorderLayout.NORTH);

        // 2. Main Area (Center Topology + Right Controls, Bottom Timeline & KV Viewer)
        JPanel mainCenter = transparentPanel(new BorderLayout(14, 0));
        topologyCanvas.setPreferredSize(new Dimension(780, 440));
        mainCenter.add(topologyCanvas, BorderLayout.CENTER);
        mainCenter.add(buildRightControls(), BorderLayout.EAST);

        JSplitPane bottomSplit = buildBottomArea();
        JSplitPane verticalSplit = new JSplitPane(JSplitPane.VERTICAL_SPLIT, mainCenter, bottomSplit);
        verticalSplit.setBackground(BG);
        verticalSplit.setBorder(null);
        verticalSplit.setDividerSize(5);
        verticalSplit.setResizeWeight(0.73);
        verticalSplit.setContinuousLayout(true);
        root.add(verticalSplit, BorderLayout.CENTER);

        setMinimumSize(new Dimension(1160, 760));
        setSize(1380, 890);
        setLocationRelativeTo(null);
    }

    private JPanel buildHeaderBar() {
        JPanel header = transparentPanel(new BorderLayout(12, 6));

        JPanel titleBox = transparentPanel(new BorderLayout(0, 2));
        JLabel title = new JLabel("RAFT / OBSERVATORY");
        title.setFont(new Font("SansSerif", Font.BOLD, 22));
        title.setForeground(TEXT);
        JLabel sub = new JLabel("Review 3  •  Replicated KV Store  •  Adaptive Elections & Live Fault Injection");
        sub.setFont(new Font("SansSerif", Font.PLAIN, 12));
        sub.setForeground(MUTED);
        titleBox.add(title, BorderLayout.NORTH);
        titleBox.add(sub, BorderLayout.SOUTH);
        header.add(titleBox, BorderLayout.WEST);

        JPanel toolbar = transparentPanel(new FlowLayout(FlowLayout.RIGHT, 8, 4));
        styleComboBox(sizeCombo);
        styleComboBox(policyCombo);
        policyCombo.setSelectedItem("COMBINED");

        toolbar.add(smallMutedLabel("Cluster:"));
        toolbar.add(sizeCombo);
        toolbar.add(smallMutedLabel("Policy:"));
        toolbar.add(policyCombo);
        toolbar.add(startClusterBtn);
        toolbar.add(stopClusterBtn);
        toolbar.add(resetDataBtn);
        toolbar.add(autoDemoBtn);
        header.add(toolbar, BorderLayout.EAST);

        return header;
    }

    private JPanel buildStatusRibbon() {
        JPanel ribbon = new JPanel(new BorderLayout(12, 0));
        ribbon.setBackground(PANEL);
        ribbon.setBorder(new CompoundBorder(new LineBorder(BORDER, 1, true), new EmptyBorder(8, 12, 8, 12)));

        statusBanner.setFont(new Font("SansSerif", Font.BOLD, 12));
        statusBanner.setForeground(BLUE);
        ribbon.add(statusBanner, BorderLayout.WEST);

        JPanel stepsPanel = transparentPanel(new FlowLayout(FlowLayout.RIGHT, 6, 0));
        for (int i = 0; i < DEMO_STEP_NAMES.length; i++) {
            JLabel badge = new JLabel(DEMO_STEP_NAMES[i]);
            badge.setOpaque(true);
            badge.setBackground(CARD_BG);
            badge.setForeground(MUTED);
            badge.setFont(new Font("SansSerif", Font.BOLD, 10));
            badge.setBorder(new CompoundBorder(new LineBorder(BORDER, 1, true), new EmptyBorder(3, 7, 3, 7)));
            demoStepBadges[i] = badge;
            stepsPanel.add(badge);
        }
        ribbon.add(stepsPanel, BorderLayout.EAST);
        return ribbon;
    }

    private JComponent buildRightControls() {
        JPanel stack = new JPanel();
        stack.setLayout(new BoxLayout(stack, BoxLayout.Y_AXIS));
        stack.setOpaque(false);

        stack.add(buildKvConsoleCard());
        stack.add(Box.createVerticalStrut(10));
        stack.add(buildFaultPanelCard());

        JScrollPane scroll = new JScrollPane(stack);
        scroll.setBorder(null);
        scroll.setOpaque(false);
        scroll.getViewport().setOpaque(false);
        scroll.setHorizontalScrollBarPolicy(ScrollPaneConstants.HORIZONTAL_SCROLLBAR_NEVER);
        scroll.setPreferredSize(new Dimension(415, 440));
        return scroll;
    }

    private JPanel buildKvConsoleCard() {
        JPanel card = sectionCard("INTERACTIVE CLIENT KV CONSOLE");
        JPanel body = transparentPanel(new BorderLayout(0, 8));

        JPanel fields = transparentPanel(new GridLayout(2, 2, 8, 6));
        fields.add(smallMutedLabel("Key"));
        fields.add(smallMutedLabel("Value (for PUT)"));
        fields.add(keyField);
        fields.add(valueField);
        body.add(fields, BorderLayout.NORTH);

        JPanel btns = transparentPanel(new GridLayout(1, 3, 8, 0));
        btns.add(putBtn);
        btns.add(getBtn);
        btns.add(deleteBtn);
        body.add(btns, BorderLayout.CENTER);

        kvResultArea.setRows(3);
        kvResultArea.setEditable(false);
        kvResultArea.setLineWrap(true);
        kvResultArea.setWrapStyleWord(true);
        kvResultArea.setBackground(INPUT_BG);
        kvResultArea.setForeground(TEXT);
        kvResultArea.setFont(new Font("Monospaced", Font.PLAIN, 11));
        kvResultArea.setBorder(new CompoundBorder(new LineBorder(BORDER, 1, true), new EmptyBorder(6, 8, 6, 8)));
        kvResultArea.setText("Client: " + clientId + "\nReady for PUT / GET / DELETE (auto-follows 307 leader redirects).");
        body.add(kvResultArea, BorderLayout.SOUTH);

        card.add(body, BorderLayout.CENTER);
        card.setMaximumSize(new Dimension(Integer.MAX_VALUE, 215));
        return card;
    }

    private JPanel buildFaultPanelCard() {
        JPanel card = sectionCard("INTERACTIVE FAULT INJECTION");
        JPanel body = transparentPanel(new BorderLayout(0, 8));

        JPanel topButtons = transparentPanel(new GridLayout(2, 2, 6, 6));
        topButtons.add(partitionLeaderBtn);
        topButtons.add(healPartitionsBtn);
        topButtons.add(jitterToggle);
        topButtons.add(stallToggle);
        body.add(topButtons, BorderLayout.NORTH);

        nodeControlRows.setLayout(new BoxLayout(nodeControlRows, BoxLayout.Y_AXIS));
        nodeControlRows.setOpaque(false);
        body.add(nodeControlRows, BorderLayout.CENTER);

        card.add(body, BorderLayout.CENTER);
        return card;
    }

    private JSplitPane buildBottomArea() {
        // Left: Event Timeline
        JPanel logCard = sectionCard("EVENT TIMELINE");
        JButton clearLogBtn = styledSmallButton("Clear", BTN_DARK, MUTED);
        clearLogBtn.addActionListener(e -> eventLog.setText(""));
        ((JPanel) logCard.getComponent(0)).add(clearLogBtn, BorderLayout.EAST);

        eventLog.setEditable(false);
        eventLog.setLineWrap(true);
        eventLog.setWrapStyleWord(true);
        eventLog.setBackground(INPUT_BG);
        eventLog.setForeground(TEXT);
        eventLog.setFont(new Font("Monospaced", Font.PLAIN, 11));
        eventLog.setMargin(new Insets(8, 10, 8, 10));
        JScrollPane logScroll = new JScrollPane(eventLog);
        logScroll.setHorizontalScrollBarPolicy(ScrollPaneConstants.HORIZONTAL_SCROLLBAR_NEVER);
        logScroll.setBorder(new LineBorder(BORDER, 1, true));
        logScroll.getViewport().setBackground(INPUT_BG);
        logCard.add(logScroll, BorderLayout.CENTER);

        // Right: Committed KV State Viewer
        JPanel kvCard = sectionCard("COMMITTED KV STATE  (/kv-dump)");
        kvTableHeader.setFont(new Font("SansSerif", Font.PLAIN, 11));
        kvTableHeader.setForeground(GREEN);
        ((JPanel) kvCard.getComponent(0)).add(kvTableHeader, BorderLayout.EAST);

        kvTable.setBackground(INPUT_BG);
        kvTable.setForeground(TEXT);
        kvTable.setGridColor(BORDER);
        kvTable.setRowHeight(22);
        kvTable.setFont(new Font("Monospaced", Font.PLAIN, 12));
        kvTable.setSelectionBackground(new Color(38, 60, 96));
        kvTable.setSelectionForeground(TEXT);
        kvTable.setShowVerticalLines(true);
        kvTable.setFillsViewportHeight(true);

        JTableHeader header = kvTable.getTableHeader();
        header.setBackground(CARD_BG);
        header.setForeground(MUTED);
        header.setFont(new Font("SansSerif", Font.BOLD, 11));
        header.setReorderingAllowed(false);

        DefaultTableCellRenderer cellRenderer = new DefaultTableCellRenderer();
        cellRenderer.setBackground(INPUT_BG);
        cellRenderer.setForeground(TEXT);
        cellRenderer.setBorder(new EmptyBorder(0, 6, 0, 6));
        kvTable.setDefaultRenderer(Object.class, cellRenderer);

        JScrollPane kvScroll = new JScrollPane(kvTable);
        kvScroll.setBorder(new LineBorder(BORDER, 1, true));
        kvScroll.getViewport().setBackground(INPUT_BG);
        kvCard.add(kvScroll, BorderLayout.CENTER);

        JSplitPane split = new JSplitPane(JSplitPane.HORIZONTAL_SPLIT, logCard, kvCard);
        split.setBackground(BG);
        split.setBorder(null);
        split.setDividerSize(6);
        split.setResizeWeight(0.60);
        split.setContinuousLayout(true);
        split.setPreferredSize(new Dimension(1200, 225));
        return split;
    }

    private void rebuildNodeControlRows() {
        nodeControlRows.removeAll();
        for (int i = 1; i <= clusterSize; i++) {
            if (controlRows[i] == null) {
                controlRows[i] = new NodeControlRow(i);
            }
            nodeControlRows.add(controlRows[i]);
            if (i < clusterSize) {
                nodeControlRows.add(Box.createVerticalStrut(5));
            }
        }
        nodeControlRows.revalidate();
        nodeControlRows.repaint();
    }

    private void wireEvents() {
        sizeCombo.addActionListener(e -> {
            if (!clusterActive && !demoRunning.get()) {
                clusterSize = sizeCombo.getSelectedIndex() == 0 ? 3 : 5;
                rebuildNodeControlRows();
                topologyCanvas.repaint();
            }
        });

        policyCombo.addActionListener(e -> {
            if (!clusterActive && !demoRunning.get()) {
                Object sel = policyCombo.getSelectedItem();
                if (sel != null) activePolicy = sel.toString();
            }
        });

        startClusterBtn.addActionListener(e -> runAsync(() -> startCluster(false)));
        stopClusterBtn.addActionListener(e -> runAsync(this::stopCluster));
        resetDataBtn.addActionListener(e -> runAsync(this::resetCleanData));
        autoDemoBtn.addActionListener(e -> runAsync(this::runAutomatedReview3Demo));

        putBtn.addActionListener(e -> runAsync(() -> handleManualKv("PUT")));
        getBtn.addActionListener(e -> runAsync(() -> handleManualKv("GET")));
        deleteBtn.addActionListener(e -> runAsync(() -> handleManualKv("DELETE")));

        partitionLeaderBtn.addActionListener(e -> runAsync(this::partitionCurrentLeader));
        healPartitionsBtn.addActionListener(e -> runAsync(this::healAllPartitions));

        jitterToggle.addActionListener(e -> {
            jitterEnabled = jitterToggle.isSelected();
            styleToggleState(jitterToggle, jitterEnabled, AMBER);
            runAsync(() -> {
                pushFaultsToAllRunning();
                logEvent(jitterEnabled
                        ? "Fault injected: Network Jitter/Loss ON (baseDelay=80ms, jitter=60ms, loss=10%)."
                        : "Fault cleared: Network Jitter/Loss OFF.");
            });
        });

        stallToggle.addActionListener(e -> {
            stallEnabled = stallToggle.isSelected();
            styleToggleState(stallToggle, stallEnabled, PURPLE);
            runAsync(() -> {
                pushFaultsToAllRunning();
                logEvent(stallEnabled
                        ? "Fault injected: Storage Stall ON (storageStallMs=120ms)."
                        : "Fault cleared: Storage Stall OFF.");
            });
        });
    }

    // --- Cluster Process Management ---
    private boolean startCluster(boolean cleanFirst) {
        if (clusterActive) {
            logEvent("Cluster is already running.");
            return true;
        }
        int size = sizeCombo.getSelectedIndex() == 0 ? 3 : 5;
        String policy = Objects.toString(policyCombo.getSelectedItem(), "COMBINED");
        clusterSize = size;
        activePolicy = policy;

        Path outDir = rootDir.resolve("out");
        if (!Files.exists(outDir.resolve("RaftMain.class"))) {
            logEvent("ERROR: Compiled RaftMain.class not found in " + outDir + ". Run .\\build.ps1 first.");
            setStatus("BUILD REQUIRED  •  Run .\\build.ps1 before starting the cluster.", RED);
            return false;
        }

        // Check port availability BEFORE modifying data directories
        List<Integer> busyPorts = new ArrayList<>();
        for (int i = 1; i <= size; i++) {
            int port = BASE_PORT + i;
            if (!isPortAvailable(port)) {
                busyPorts.add(port);
            }
        }
        if (!busyPorts.isEmpty()) {
            logEvent("ERROR: Ports already in use: " + busyPorts + ". Stop conflicting processes first.");
            setStatus("PORT CONFLICT  •  Ports in use: " + busyPorts, RED);
            return false;
        }

        if (cleanFirst) {
            deleteDirectoryQuietly(dataRoot);
        }

        try {
            Files.createDirectories(logsDir);
        } catch (IOException ex) {
            logEvent("ERROR: Cannot create data directory: " + ex.getMessage());
            return false;
        }

        for (int i = 1; i <= MAX_NODES; i++) {
            nodes[i].reset();
            dropPeersByNode.get(i).clear();
        }
        jitterEnabled = false;
        stallEnabled = false;
        SwingUtilities.invokeLater(() -> {
            jitterToggle.setSelected(false);
            stallToggle.setSelected(false);
            styleToggleState(jitterToggle, false, AMBER);
            styleToggleState(stallToggle, false, PURPLE);
            rebuildNodeControlRows();
        });

        clusterActive = true;
        logEvent(String.format("Starting %d-node Raft cluster [policy=%s, ports=%d-%d]...",
                size, policy, BASE_PORT + 1, BASE_PORT + size));
        setStatus(String.format("STARTING  •  %d nodes (%s) on 127.0.0.1:%d-%d...",
                size, policy, BASE_PORT + 1, BASE_PORT + size), BLUE);

        for (int i = 1; i <= size; i++) {
            if (!spawnNode(i)) {
                stopCluster();
                return false;
            }
        }

        updateControlStates();
        return true;
    }

    private boolean spawnNode(int id) {
        int port = BASE_PORT + id;
        StringBuilder peers = new StringBuilder();
        for (int j = 1; j <= clusterSize; j++) {
            if (j == id) continue;
            if (peers.length() > 0) peers.append(',');
            peers.append(j).append(':').append(BASE_PORT + j);
        }

        Path nodeData = dataRoot.resolve("node" + id);
        Path nodeLog = logsDir.resolve("node" + id + ".log");
        try {
            Files.createDirectories(nodeData);
            Files.createDirectories(logsDir);
        } catch (IOException ex) {
            logEvent("ERROR preparing node " + id + " dir: " + ex.getMessage());
            return false;
        }

        String javaExe = resolveJavaExecutable();
        long seed = 202600L + id * 37L;
        List<String> cmd = List.of(
                javaExe,
                "-cp", "out",
                "RaftMain",
                "--id", String.valueOf(id),
                "--port", String.valueOf(port),
                "--peers", peers.toString(),
                "--data", nodeData.toString(),
                "--policy", activePolicy,
                "--seed", String.valueOf(seed)
        );

        try {
            ProcessBuilder pb = new ProcessBuilder(cmd)
                    .directory(rootDir.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(nodeLog.toFile()));
            Process proc = pb.start();
            nodeProcesses.put(id, proc);
            nodes[id].processRunning = true;
            logEvent(String.format("Spawned Node %d (pid=%d, port=%d, policy=%s).", id, proc.pid(), port, activePolicy));
            return true;
        } catch (IOException ex) {
            logEvent("ERROR launching Node " + id + ": " + ex.getMessage());
            return false;
        }
    }

    private void stopCluster() {
        clusterActive = false;
        logEvent("Stopping all Raft nodes...");
        for (int i = 1; i <= MAX_NODES; i++) {
            Process p = nodeProcesses.remove(i);
            if (p != null) {
                killProcessTree(p);
            }
            nodes[i].reset();
            dropPeersByNode.get(i).clear();
        }
        jitterEnabled = false;
        stallEnabled = false;
        SwingUtilities.invokeLater(() -> {
            jitterToggle.setSelected(false);
            stallToggle.setSelected(false);
            styleToggleState(jitterToggle, false, AMBER);
            styleToggleState(stallToggle, false, PURPLE);
            kvTableModel.setRowCount(0);
            kvTableHeader.setText("Cluster stopped");
            topologyCanvas.repaint();
        });
        setStatus("STOPPED  •  All node processes terminated cleanly.", MUTED);
        updateControlStates();
    }

    private void resetCleanData() {
        if (demoRunning.get()) return;
        stopCluster();
        deleteDirectoryQuietly(dataRoot);
        resetDemoBadges();
        logEvent("Cleared observatory data directory: " + dataRoot);
        setStatus("CLEAN STATE  •  Data reset complete. Ready to start a fresh cluster.", BLUE);
    }

    private void killSingleNode(int id) {
        Process p = nodeProcesses.remove(id);
        if (p != null) {
            long pid = p.pid();
            killProcessTree(p);
            nodes[id].processRunning = false;
            nodes[id].markOffline();
            logEvent(String.format("FAULT: Killed Node %d (pid=%d).", id, pid));
            SwingUtilities.invokeLater(topologyCanvas::repaint);
            updateControlStates();
        }
    }

    private void restartSingleNode(int id) {
        if (!clusterActive) return;
        if (nodeProcesses.containsKey(id)) return;
        if (spawnNode(id)) {
            logEvent("RECOVERY: Restarted Node " + id + " with persistent WAL/meta intact.");
            // Re-apply active faults once its HTTP server binds
            actionExecutor.submit(() -> {
                for (int attempt = 0; attempt < 25; attempt++) {
                    if (!clusterActive || !nodeProcesses.containsKey(id)) return;
                    if (pushFaultsToNode(id)) break;
                    sleepQuiet(150);
                }
            });
            updateControlStates();
        }
    }

    private void emergencyCleanupAllNodes() {
        for (Map.Entry<Integer, Process> entry : nodeProcesses.entrySet()) {
            killProcessTree(entry.getValue());
        }
        nodeProcesses.clear();
    }

    private void shutdownAndExit() {
        if (!shuttingDown.compareAndSet(false, true)) return;
        poller.shutdownNow();
        stopCluster();
        actionExecutor.shutdownNow();
        dispose();
        System.exit(0);
    }

    static void killProcessTree(Process proc) {
        if (proc == null) return;
        long pid = proc.pid();
        boolean windows = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
        if (windows) {
            try {
                Process tk = new ProcessBuilder("taskkill", "/PID", String.valueOf(pid), "/T", "/F")
                        .redirectErrorStream(true)
                        .start();
                tk.waitFor(2500, TimeUnit.MILLISECONDS);
            } catch (Exception ignored) {
                // fallback below
            }
        } else {
            try {
                proc.descendants().forEach(ProcessHandle::destroyForcibly);
            } catch (Exception ignored) {
            }
        }
        try {
            proc.destroyForcibly();
            proc.waitFor(1000, TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {
        }
    }

    private static boolean isPortAvailable(int port) {
        try (ServerSocket ss = new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
            ss.setReuseAddress(true);
            return true;
        } catch (IOException ex) {
            return false;
        }
    }

    private static String resolveJavaExecutable() {
        boolean win = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
        Path bin = Path.of(System.getProperty("java.home"), "bin", win ? "java.exe" : "java");
        return Files.isRegularFile(bin) ? bin.toString() : "java";
    }

    // --- Live Polling ---
    private void pollClusterTick() {
        if (shuttingDown.get() || !clusterActive) return;
        if (!pollInFlight.compareAndSet(false, true)) return;
        try {
            int leaderId = -1;
            int leaderTerm = -1;
            int onlineCount = 0;

            for (int i = 1; i <= clusterSize; i++) {
                Process proc = nodeProcesses.get(i);
                boolean procAlive = proc != null && proc.isAlive();
                nodes[i].processRunning = procAlive;
                if (!procAlive) {
                    if (proc != null) nodeProcesses.remove(i, proc);
                    nodes[i].markOffline();
                    continue;
                }
                if (pollNodeStatus(i)) {
                    onlineCount++;
                    if ("LEADER".equals(nodes[i].role) && nodes[i].term >= leaderTerm) {
                        leaderTerm = nodes[i].term;
                        leaderId = i;
                    }
                } else {
                    nodes[i].markOffline();
                }
            }

            Map<String, String> kvSnapshot = null;
            int dumpCommit = 0;
            int dumpApplied = 0;
            if (leaderId > 0) {
                KvDumpResult dump = fetchKvDump(leaderId);
                if (dump != null) {
                    kvSnapshot = dump.kv;
                    dumpCommit = dump.commitIndex;
                    dumpApplied = dump.lastApplied;
                }
            }

            final int finalLeaderId = leaderId;
            final int finalLeaderTerm = leaderTerm;
            final int finalOnlineCount = onlineCount;
            final Map<String, String> finalKv = kvSnapshot;
            final int finalCommit = dumpCommit;
            final int finalApplied = dumpApplied;

            SwingUtilities.invokeLater(() -> {
                topologyCanvas.repaint();
                boolean busy = demoRunning.get();
                for (int i = 1; i <= clusterSize; i++) {
                    if (controlRows[i] != null) {
                        controlRows[i].refresh(nodes[i], busy);
                    }
                }
                if (!busy && clusterActive) {
                    if (finalLeaderId > 0) {
                        statusBanner.setText(String.format(
                                "LIVE (%s)  •  Leader: Node %d  •  Term: %d  •  Online: %d/%d  •  Commit: %d",
                                activePolicy, finalLeaderId, finalLeaderTerm, finalOnlineCount, clusterSize,
                                nodes[finalLeaderId].commitIndex));
                        statusBanner.setForeground(GREEN);
                    } else {
                        statusBanner.setText(String.format(
                                "ELECTING (%s)  •  No active leader  •  Online: %d/%d",
                                activePolicy, finalOnlineCount, clusterSize));
                        statusBanner.setForeground(AMBER);
                    }
                }
                if (finalKv != null) {
                    updateKvTable(finalLeaderId, finalCommit, finalApplied, finalKv);
                } else if (finalLeaderId < 0) {
                    kvTableHeader.setText("No active leader");
                    kvTableHeader.setForeground(AMBER);
                }
            });
        } finally {
            pollInFlight.set(false);
        }
    }

    private boolean pollNodeStatus(int id) {
        NodeState st = nodes[id];
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + st.port + "/status"))
                .timeout(Duration.ofMillis(450))
                .GET()
                .build();
        try {
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() != 200) return false;
            Map<String, Object> obj = MiniJson.parseObject(resp.body());
            st.reachable = true;
            st.role = MiniJson.getString(obj, "role", "FOLLOWER");
            st.term = MiniJson.getInt(obj, "term", 0);
            st.leaderId = MiniJson.getInt(obj, "leaderId", -1);
            st.votedFor = MiniJson.getInt(obj, "votedFor", -1);
            st.commitIndex = MiniJson.getInt(obj, "commitIndex", 0);
            st.lastApplied = MiniJson.getInt(obj, "lastApplied", 0);
            st.logLength = MiniJson.getInt(obj, "logLength", 0);
            st.lastLogTerm = MiniJson.getInt(obj, "lastLogTerm", 0);
            st.policy = MiniJson.getString(obj, "policy", activePolicy);
            st.estimateDMs = MiniJson.getDouble(obj, "estimateDMs", 0.0);
            st.muMs = MiniJson.getDouble(obj, "muMs", 0.0);
            st.devMs = MiniJson.getDouble(obj, "devMs", 0.0);
            st.sampleCount = MiniJson.getInt(obj, "sampleCount", 0);
            st.failureStreak = MiniJson.getInt(obj, "failureStreak", 0);
            st.electionAttempts = MiniJson.getInt(obj, "electionAttempts", 0);
            st.failedRounds = MiniJson.getInt(obj, "failedRounds", 0);
            st.walSyncCount = MiniJson.getLong(obj, "walSyncCount", 0L);
            st.walAvgSyncMs = MiniJson.getDouble(obj, "walAvgSyncMs", 0.0);
            st.kvSize = MiniJson.getInt(obj, "kvSize", 0);
            return true;
        } catch (Exception ex) {
            return false;
        }
    }

    static final class KvDumpResult {
        final int commitIndex;
        final int lastApplied;
        final Map<String, String> kv;

        KvDumpResult(int commitIndex, int lastApplied, Map<String, String> kv) {
            this.commitIndex = commitIndex;
            this.lastApplied = lastApplied;
            this.kv = kv;
        }
    }

    private KvDumpResult fetchKvDump(int nodeId) {
        int port = BASE_PORT + nodeId;
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + port + "/kv-dump"))
                .timeout(Duration.ofMillis(500))
                .GET()
                .build();
        try {
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() != 200) return null;
            Map<String, Object> obj = MiniJson.parseObject(resp.body());
            int commit = MiniJson.getInt(obj, "commitIndex", 0);
            int applied = MiniJson.getInt(obj, "lastApplied", 0);
            Map<String, String> kv = new TreeMap<>();
            Object rawKv = obj.get("kv");
            if (rawKv instanceof Map<?, ?> m) {
                for (Map.Entry<?, ?> e : m.entrySet()) {
                    if (e.getKey() != null) {
                        kv.put(String.valueOf(e.getKey()), e.getValue() == null ? "" : String.valueOf(e.getValue()));
                    }
                }
            }
            return new KvDumpResult(commit, applied, kv);
        } catch (Exception ex) {
            return null;
        }
    }

    private void updateKvTable(int leaderId, int commitIdx, int appliedIdx, Map<String, String> kv) {
        kvTableHeader.setText(String.format("Leader N%d  •  C=%d  A=%d  •  %d keys", leaderId, commitIdx, appliedIdx, kv.size()));
        kvTableHeader.setForeground(GREEN);

        boolean changed = kvTableModel.getRowCount() != kv.size();
        if (!changed) {
            int row = 0;
            for (Map.Entry<String, String> e : kv.entrySet()) {
                if (!Objects.equals(kvTableModel.getValueAt(row, 0), e.getKey())
                        || !Objects.equals(kvTableModel.getValueAt(row, 1), e.getValue())) {
                    changed = true;
                    break;
                }
                row++;
            }
        }
        if (changed) {
            kvTableModel.setRowCount(0);
            for (Map.Entry<String, String> e : kv.entrySet()) {
                kvTableModel.addRow(new Object[]{e.getKey(), e.getValue()});
            }
        }
    }

    // --- Interactive Client KV Console ---
    private void handleManualKv(String op) {
        if (!clusterActive) {
            setKvResult("Cluster is not running. Click Start Cluster first.", AMBER);
            return;
        }
        String key = keyField.getText().trim();
        String val = valueField.getText();
        if (key.isEmpty()) {
            setKvResult("Key must not be empty.", RED);
            return;
        }
        long seq = clientSeq.getAndIncrement();
        KvResponse res = executeKvWithRedirect(op, key, val, seq, null);
        if (res.ok) {
            String detail = switch (op) {
                case "PUT" -> String.format("200 OK  PUT %s = \"%s\"\nIndex: %d  |  Term: %d  |  Leader: N%d  |  Cached: %s\nLatency: %.1f ms  |  clientId=%s  seq=%d",
                        key, res.value, res.index, res.term, res.leaderId, res.cached, res.latencyMs, clientId, seq);
                case "GET" -> String.format("200 OK  GET %s -> %s\nIndex: %d  |  Term: %d  |  Leader: N%d  |  Cached: %s\nLatency: %.1f ms  |  clientId=%s  seq=%d",
                        key, res.found ? ("\"" + res.value + "\"") : "<NOT FOUND>", res.index, res.term, res.leaderId, res.cached, res.latencyMs, clientId, seq);
                case "DELETE" -> String.format("200 OK  DELETE %s (existed=%s)\nIndex: %d  |  Term: %d  |  Leader: N%d  |  Cached: %s\nLatency: %.1f ms  |  clientId=%s  seq=%d",
                        key, res.existed, res.index, res.term, res.leaderId, res.cached, res.latencyMs, clientId, seq);
                default -> res.rawBody;
            };
            setKvResult(detail, GREEN);
            logEvent(String.format("CLIENT %s key='%s' -> OK (idx=%d, term=%d, leader=N%d, %.1fms)",
                    op, key, res.index, res.term, res.leaderId, res.latencyMs));
        } else {
            String detail = String.format("FAILED (%d)  %s %s\nError: %s\nLatency: %.1f ms  |  clientId=%s  seq=%d",
                    res.statusCode, op, key, res.error, res.latencyMs, clientId, seq);
            setKvResult(detail, RED);
            logEvent(String.format("CLIENT %s key='%s' -> FAIL (http=%d, err=%s, %.1fms)",
                    op, key, res.statusCode, res.error, res.latencyMs));
        }
    }

    private void setKvResult(String text, Color color) {
        SwingUtilities.invokeLater(() -> {
            kvResultArea.setForeground(color);
            kvResultArea.setText(text);
        });
    }

    private KvResponse executeKvWithRedirect(String op, String key, String value, long seq, Set<Integer> excludeNodes) {
        long startNs = System.nanoTime();
        List<Integer> candidates = new ArrayList<>();
        int leader = findBestLeaderId(excludeNodes);
        if (leader > 0) candidates.add(leader);
        for (int i = 1; i <= clusterSize; i++) {
            if (excludeNodes != null && excludeNodes.contains(i)) continue;
            if (i != leader && nodes[i].processRunning) {
                candidates.add(i);
            }
        }
        if (candidates.isEmpty()) {
            return new KvResponse(0, false, op, key, "", false, false, 0, 0, -1, -1, false,
                    "NO_ONLINE_NODES", elapsedMs(startNs), "");
        }

        KvResponse last = null;
        Set<Integer> triedPorts = new HashSet<>();
        int targetPort = BASE_PORT + candidates.get(0);
        int candidateCursor = 1;

        for (int hop = 0; hop < clusterSize + 3; hop++) {
            triedPorts.add(targetPort);
            KvResponse resp = executeKvSingle(targetPort, op, key, value, seq, 5500);
            last = resp;
            if (resp.ok) {
                return new KvResponse(resp.statusCode, true, resp.op, resp.key, resp.value, resp.found,
                        resp.existed, resp.index, resp.term, resp.leaderId, resp.leaderPort,
                        resp.cached, resp.error, elapsedMs(startNs), resp.rawBody);
            }
            if (resp.statusCode == 307) {
                int redirPort = resp.leaderPort > 0 ? resp.leaderPort : (resp.leaderId > 0 ? BASE_PORT + resp.leaderId : -1);
                int redirNodeId = redirPort - BASE_PORT;
                if (redirPort > 0 && (excludeNodes == null || !excludeNodes.contains(redirNodeId)) && !triedPorts.contains(redirPort)) {
                    targetPort = redirPort;
                    continue;
                }
            }
            // Fallback to next untried candidate
            int nextPort = -1;
            while (candidateCursor < candidates.size()) {
                int p = BASE_PORT + candidates.get(candidateCursor++);
                if (!triedPorts.contains(p)) {
                    nextPort = p;
                    break;
                }
            }
            if (nextPort < 0) break;
            targetPort = nextPort;
        }

        return last != null
                ? new KvResponse(last.statusCode, false, op, key, "", false, false, last.index, last.term,
                        last.leaderId, last.leaderPort, false, last.error, elapsedMs(startNs), last.rawBody)
                : new KvResponse(0, false, op, key, "", false, false, 0, 0, -1, -1, false,
                        "REQUEST_FAILED", elapsedMs(startNs), "");
    }

    private KvResponse executeKvSingle(int port, String op, String key, String value, long seq, int timeoutMs) {
        long startNs = System.nanoTime();
        String encKey = URLEncoder.encode(key, StandardCharsets.UTF_8).replace("+", "%20");
        String url = String.format("http://127.0.0.1:%d/kv/%s?clientId=%s&seq=%d",
                port, encKey, URLEncoder.encode(clientId, StandardCharsets.UTF_8), seq);
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofMillis(timeoutMs));
        switch (op) {
            case "PUT" -> b.PUT(HttpRequest.BodyPublishers.ofString(value == null ? "" : value, StandardCharsets.UTF_8));
            case "DELETE" -> b.DELETE();
            default -> b.GET();
        }
        try {
            HttpResponse<String> resp = httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            double ms = elapsedMs(startNs);
            String body = resp.body() == null ? "" : resp.body();
            Map<String, Object> obj = MiniJson.parseObjectQuiet(body);
            boolean ok = resp.statusCode() == 200 && MiniJson.getBoolean(obj, "ok", true);
            return new KvResponse(
                    resp.statusCode(),
                    ok,
                    MiniJson.getString(obj, "op", op),
                    MiniJson.getString(obj, "key", key),
                    MiniJson.getString(obj, "value", ""),
                    MiniJson.getBoolean(obj, "found", false),
                    MiniJson.getBoolean(obj, "existed", false),
                    MiniJson.getInt(obj, "index", 0),
                    MiniJson.getInt(obj, "term", 0),
                    MiniJson.getInt(obj, "leaderId", -1),
                    MiniJson.getInt(obj, "leaderPort", -1),
                    MiniJson.getBoolean(obj, "cached", false),
                    MiniJson.getString(obj, "error", ok ? "" : ("HTTP_" + resp.statusCode())),
                    ms,
                    body
            );
        } catch (Exception ex) {
            return new KvResponse(0, false, op, key, "", false, false, 0, 0, -1, -1, false,
                    ex.getClass().getSimpleName() + (ex.getMessage() != null ? ": " + ex.getMessage() : ""),
                    elapsedMs(startNs), "");
        }
    }

    // --- Fault Injection Controls ---
    private int partitionCurrentLeader() {
        int leader = findBestLeaderId(null);
        if (leader < 0) {
            logEvent("Cannot partition: no active leader found.");
            return -1;
        }
        applySymmetricPartition(leader);
        logEvent(String.format("FAULT: Partitioned Leader Node %d symmetrically from all peers.", leader));
        SwingUtilities.invokeLater(topologyCanvas::repaint);
        return leader;
    }

    private void applySymmetricPartition(int isolatedId) {
        for (int i = 1; i <= clusterSize; i++) {
            Set<Integer> drops = dropPeersByNode.get(i);
            if (i == isolatedId) {
                for (int j = 1; j <= clusterSize; j++) {
                    if (j != isolatedId) drops.add(j);
                }
            } else {
                drops.add(isolatedId);
            }
        }
        pushFaultsToAllRunning();
    }

    private void healAllPartitions() {
        for (int i = 1; i <= MAX_NODES; i++) {
            dropPeersByNode.get(i).clear();
        }
        pushFaultsToAllRunning();
        logEvent("RECOVERY: Healed all network partitions across cluster.");
        SwingUtilities.invokeLater(topologyCanvas::repaint);
    }

    private void pushFaultsToAllRunning() {
        for (int i = 1; i <= clusterSize; i++) {
            if (nodes[i].processRunning) {
                pushFaultsToNode(i);
            }
        }
    }

    private boolean pushFaultsToNode(int id) {
        Set<Integer> drops = new TreeSet<>(dropPeersByNode.get(id));
        StringBuilder sb = new StringBuilder();
        sb.append("{\"dropPeers\":[");
        boolean first = true;
        for (int p : drops) {
            if (!first) sb.append(',');
            first = false;
            sb.append(p);
        }
        sb.append("],\"baseDelayMs\":").append(jitterEnabled ? 80 : 0);
        sb.append(",\"jitterMs\":").append(jitterEnabled ? 60 : 0);
        sb.append(",\"lossRate\":").append(jitterEnabled ? "0.10" : "0.0");
        sb.append(",\"storageStallMs\":").append(stallEnabled ? 120 : 0);
        sb.append('}');

        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + (BASE_PORT + id) + "/admin/faults"))
                .timeout(Duration.ofMillis(1200))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(sb.toString(), StandardCharsets.UTF_8))
                .build();
        try {
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return resp.statusCode() == 200;
        } catch (Exception ex) {
            return false;
        }
    }

    // --- Automated Review 3 Demonstration ---
    private void runAutomatedReview3Demo() {
        if (!demoRunning.compareAndSet(false, true)) return;
        updateControlStates();
        resetDemoBadges();
        logEvent("=== AUTOMATED REVIEW 3 DEMONSTRATION STARTED ===");
        setStatus("DEMO RUNNING  •  Initializing clean cluster...", BLUE);

        try {
            // Start cleanly if not already running, or reset fresh for clean deterministic demo
            if (clusterActive) {
                stopCluster();
                sleepQuiet(350);
            }
            if (!startCluster(true)) {
                throw new IllegalStateException("Failed to start cluster.");
            }

            // Step 1: Elect leader + PUT + GET
            setBadgeState(0, AMBER);
            setStatus("DEMO [1/6]  •  Waiting for initial leader election & testing PUT/GET...", BLUE);
            int initialLeader = waitForLeader(null, 0, 10_000);
            if (initialLeader < 0) throw new IllegalStateException("No initial leader elected within 10s.");
            logEvent(String.format("DEMO [1/6] Initial leader elected: Node %d (term=%d).", initialLeader, nodes[initialLeader].term));

            KvResponse put1 = executeKvWithRedirect("PUT", "demo_key", "review3_v1", clientSeq.getAndIncrement(), null);
            if (!put1.ok) throw new IllegalStateException("Initial PUT failed: " + put1.error);
            KvResponse get1 = executeKvWithRedirect("GET", "demo_key", "", clientSeq.getAndIncrement(), null);
            if (!get1.ok || !get1.found || !"review3_v1".equals(get1.value)) {
                throw new IllegalStateException("Initial GET mismatch: found=" + get1.found + " val=" + get1.value);
            }
            logEvent(String.format("DEMO [1/6] PASS: PUT/GET demo_key='review3_v1' committed at index=%d, term=%d (%.1fms).",
                    put1.index, put1.term, put1.latencyMs));
            setBadgeState(0, GREEN);
            sleepQuiet(600);

            // Step 2: Kill Leader & Re-election
            setBadgeState(1, AMBER);
            int oldLeader = findBestLeaderId(null);
            int oldTerm = nodes[oldLeader].term;
            setStatus("DEMO [2/6]  •  Killing Leader Node " + oldLeader + " & waiting for failover...", AMBER);
            killSingleNode(oldLeader);

            int newLeader = waitForLeader(Set.of(oldLeader), oldTerm, 12_000);
            if (newLeader < 0) throw new IllegalStateException("Re-election did not complete within 12s.");
            logEvent(String.format("DEMO [2/6] PASS: Failover complete -> New Leader Node %d (term=%d > %d).",
                    newLeader, nodes[newLeader].term, oldTerm));
            setBadgeState(1, GREEN);
            sleepQuiet(500);

            // Step 3: Verify acknowledged write survives on new leader
            setBadgeState(2, AMBER);
            setStatus("DEMO [3/6]  •  Verifying acknowledged write survives crash on Node " + newLeader + "...", BLUE);
            KvResponse getAfterKill = executeKvWithRedirect("GET", "demo_key", "", clientSeq.getAndIncrement(), Set.of(oldLeader));
            if (!getAfterKill.ok || !getAfterKill.found || !"review3_v1".equals(getAfterKill.value)) {
                throw new IllegalStateException("Acknowledged write lost after leader kill!");
            }
            KvResponse putAfterKill = executeKvWithRedirect("PUT", "after_crash", "survived_failover", clientSeq.getAndIncrement(), Set.of(oldLeader));
            if (!putAfterKill.ok) throw new IllegalStateException("Post-failover PUT failed: " + putAfterKill.error);
            logEvent(String.format("DEMO [3/6] PASS: demo_key survived! New write after_crash committed at index=%d.", putAfterKill.index));
            setBadgeState(2, GREEN);
            sleepQuiet(500);

            // Step 4: Restart Old Leader & Verify Log Repair
            setBadgeState(3, AMBER);
            setStatus("DEMO [4/6]  •  Restarting old Leader Node " + oldLeader + " & verifying WAL/log repair...", BLUE);
            restartSingleNode(oldLeader);
            int targetCommit = putAfterKill.index;
            boolean repaired = waitUntil(10_000, () ->
                    nodes[oldLeader].reachable
                            && "FOLLOWER".equals(nodes[oldLeader].role)
                            && nodes[oldLeader].commitIndex >= targetCommit
                            && nodes[oldLeader].lastApplied >= targetCommit
            );
            if (!repaired) {
                throw new IllegalStateException(String.format("Node %d did not repair/catch up (role=%s, commit=%d, target=%d).",
                        oldLeader, nodes[oldLeader].role, nodes[oldLeader].commitIndex, targetCommit));
            }
            logEvent(String.format("DEMO [4/6] PASS: Node %d rejoined as FOLLOWER and caught up (commit=%d, applied=%d).",
                    oldLeader, nodes[oldLeader].commitIndex, nodes[oldLeader].lastApplied));
            setBadgeState(3, GREEN);
            sleepQuiet(600);

            // Step 5: Partition Current Leader -> Majority PUT succeeds, Minority PUT fails
            setBadgeState(4, AMBER);
            int partitionedLeader = findBestLeaderId(null);
            if (partitionedLeader < 0) throw new IllegalStateException("No leader available to partition.");
            int prePartTerm = nodes[partitionedLeader].term;
            setStatus("DEMO [5/6]  •  Partitioning Leader Node " + partitionedLeader + ": testing Majority vs Minority...", AMBER);
            applySymmetricPartition(partitionedLeader);
            logEvent(String.format("DEMO [5/6] Partitioned Leader Node %d from peers.", partitionedLeader));

            int majLeader = waitForLeader(Set.of(partitionedLeader), prePartTerm, 12_000);
            if (majLeader < 0) throw new IllegalStateException("Majority partition failed to elect a new leader.");
            logEvent(String.format("DEMO [5/6] Majority elected Node %d (term=%d).", majLeader, nodes[majLeader].term));

            KvResponse majPut = executeKvWithRedirect("PUT", "majority_key", "majority_ok", clientSeq.getAndIncrement(), Set.of(partitionedLeader));
            if (!majPut.ok) throw new IllegalStateException("Majority PUT failed: " + majPut.error);
            logEvent(String.format("DEMO [5/6] Majority PUT succeeded at index=%d on Node %d.", majPut.index, majPut.leaderId));

            // Minority PUT sent directly to partitioned old leader (no redirect following)
            KvResponse minPut = executeKvSingle(BASE_PORT + partitionedLeader, "PUT", "minority_key", "must_fail", clientSeq.getAndIncrement(), 2200);
            if (minPut.ok) {
                throw new IllegalStateException("SAFETY VIOLATION: Minority PUT unexpectedly succeeded!");
            }
            logEvent(String.format("DEMO [5/6] PASS: Minority PUT blocked on Node %d (http=%d, err=%s) while Majority committed.",
                    partitionedLeader, minPut.statusCode, minPut.error));
            setBadgeState(4, GREEN);
            sleepQuiet(600);

            // Step 6: Heal Partition & Verify Convergence
            setBadgeState(5, AMBER);
            setStatus("DEMO [6/6]  •  Healing partition & verifying step-down + state convergence...", BLUE);
            healAllPartitions();
            int finalTargetCommit = majPut.index;
            boolean converged = waitUntil(12_000, () -> {
                int leaderCount = 0;
                int commonTerm = -1;
                for (int i = 1; i <= clusterSize; i++) {
                    NodeState s = nodes[i];
                    if (!s.reachable) return false;
                    if ("LEADER".equals(s.role)) leaderCount++;
                    if (commonTerm < 0) commonTerm = s.term;
                    if (s.term != commonTerm) return false;
                    if (s.commitIndex < finalTargetCommit || s.lastApplied < finalTargetCommit) return false;
                }
                return leaderCount == 1 && !"LEADER".equals(nodes[partitionedLeader].role);
            });
            if (!converged) {
                throw new IllegalStateException("Cluster did not converge within 12s after healing partition.");
            }

            KvResponse checkMaj = executeKvWithRedirect("GET", "majority_key", "", clientSeq.getAndIncrement(), null);
            KvResponse checkMin = executeKvWithRedirect("GET", "minority_key", "", clientSeq.getAndIncrement(), null);
            if (!checkMaj.ok || !checkMaj.found || !"majority_ok".equals(checkMaj.value)) {
                throw new IllegalStateException("Post-heal majority_key missing or corrupted.");
            }
            if (!checkMin.ok || checkMin.found) {
                throw new IllegalStateException("Post-heal minority_key unexpectedly committed!");
            }

            logEvent("DEMO [6/6] PASS: Partition healed — old leader stepped down, all nodes converged, majority_key intact & minority_key absent.");
            logEvent("=== AUTOMATED REVIEW 3 DEMONSTRATION PASSED (6/6 CHECKS) ===");
            setBadgeState(5, GREEN);
            setStatus("DEMO COMPLETE  •  ALL 6 REVIEW 3 CHECKS PASSED! Cluster remains LIVE for interactive testing.", GREEN);
        } catch (Exception ex) {
            logEvent("DEMO FAILED: " + ex.getMessage());
            setStatus("DEMO FAILED  •  " + ex.getMessage(), RED);
            markActiveBadgeFailed();
        } finally {
            demoRunning.set(false);
            updateControlStates();
        }
    }

    private int waitForLeader(Set<Integer> excludeIds, int minTermExclusive, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline && clusterActive && !shuttingDown.get()) {
            for (int i = 1; i <= clusterSize; i++) {
                if (excludeIds != null && excludeIds.contains(i)) continue;
                NodeState s = nodes[i];
                if (s.reachable && "LEADER".equals(s.role) && s.term > minTermExclusive) {
                    return i;
                }
            }
            sleepQuiet(150);
        }
        return -1;
    }

    private boolean waitUntil(long timeoutMs, java.util.function.BooleanSupplier cond) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline && clusterActive && !shuttingDown.get()) {
            if (cond.getAsBoolean()) return true;
            sleepQuiet(150);
        }
        return false;
    }

    private int findBestLeaderId(Set<Integer> excludeIds) {
        int bestId = -1;
        int bestTerm = -1;
        for (int i = 1; i <= clusterSize; i++) {
            if (excludeIds != null && excludeIds.contains(i)) continue;
            NodeState s = nodes[i];
            if (s.reachable && "LEADER".equals(s.role) && s.term >= bestTerm) {
                bestTerm = s.term;
                bestId = i;
            }
        }
        return bestId;
    }

    // --- UI Helpers ---
    private void updateControlStates() {
        SwingUtilities.invokeLater(() -> {
            boolean busy = demoRunning.get();
            boolean live = clusterActive;
            sizeCombo.setEnabled(!live && !busy);
            policyCombo.setEnabled(!live && !busy);
            startClusterBtn.setEnabled(!live && !busy);
            stopClusterBtn.setEnabled(live && !busy);
            resetDataBtn.setEnabled(!busy);
            autoDemoBtn.setEnabled(!busy);

            putBtn.setEnabled(live && !busy);
            getBtn.setEnabled(live && !busy);
            deleteBtn.setEnabled(live && !busy);
            partitionLeaderBtn.setEnabled(live && !busy);
            healPartitionsBtn.setEnabled(live && !busy);
            jitterToggle.setEnabled(live && !busy);
            stallToggle.setEnabled(live && !busy);

            for (int i = 1; i <= clusterSize; i++) {
                if (controlRows[i] != null) {
                    controlRows[i].refresh(nodes[i], busy);
                }
            }
        });
    }

    private void resetDemoBadges() {
        SwingUtilities.invokeLater(() -> {
            for (JLabel b : demoStepBadges) {
                b.setBackground(CARD_BG);
                b.setForeground(MUTED);
                b.setBorder(new CompoundBorder(new LineBorder(BORDER, 1, true), new EmptyBorder(3, 7, 3, 7)));
            }
        });
    }

    private void setBadgeState(int idx, Color accent) {
        SwingUtilities.invokeLater(() -> {
            JLabel b = demoStepBadges[idx];
            Color bg = accent == GREEN ? new Color(22, 62, 54)
                    : accent == AMBER ? new Color(68, 52, 24)
                    : new Color(76, 28, 38);
            b.setBackground(bg);
            b.setForeground(accent);
            b.setBorder(new CompoundBorder(new LineBorder(accent, 1, true), new EmptyBorder(3, 7, 3, 7)));
        });
    }

    private void markActiveBadgeFailed() {
        SwingUtilities.invokeLater(() -> {
            for (int i = 0; i < demoStepBadges.length; i++) {
                if (AMBER.equals(demoStepBadges[i].getForeground())) {
                    setBadgeState(i, RED);
                }
            }
        });
    }

    private void setStatus(String text, Color color) {
        SwingUtilities.invokeLater(() -> {
            statusBanner.setText(text);
            statusBanner.setForeground(color);
        });
    }

    private void logEvent(String msg) {
        String line = "[" + LocalTime.now().format(TIME_FMT) + "] " + msg + "\n";
        SwingUtilities.invokeLater(() -> {
            eventLog.append(line);
            eventLog.setCaretPosition(eventLog.getDocument().getLength());
        });
    }

    private void runAsync(Runnable task) {
        actionExecutor.submit(task);
    }

    static Color roleColor(String role) {
        return switch (role) {
            case "LEADER" -> GREEN;
            case "FOLLOWER" -> BLUE;
            case "CANDIDATE" -> AMBER;
            default -> MUTED;
        };
    }

    private static JPanel transparentPanel(LayoutManager layout) {
        JPanel p = new JPanel(layout);
        p.setOpaque(false);
        return p;
    }

    private static JPanel sectionCard(String titleText) {
        JPanel card = new JPanel(new BorderLayout(0, 8));
        card.setBackground(PANEL);
        card.setBorder(new CompoundBorder(new LineBorder(BORDER, 1, true), new EmptyBorder(10, 12, 10, 12)));

        JPanel hdr = transparentPanel(new BorderLayout());
        JLabel lbl = new JLabel(titleText);
        lbl.setFont(new Font("SansSerif", Font.BOLD, 11));
        lbl.setForeground(MUTED);
        hdr.add(lbl, BorderLayout.WEST);
        card.add(hdr, BorderLayout.NORTH);
        return card;
    }

    private static JLabel smallMutedLabel(String text) {
        JLabel l = new JLabel(text);
        l.setFont(new Font("SansSerif", Font.BOLD, 11));
        l.setForeground(MUTED);
        return l;
    }

    private static JTextField styledTextField(String initial) {
        JTextField tf = new JTextField(initial);
        tf.setBackground(INPUT_BG);
        tf.setForeground(TEXT);
        tf.setCaretColor(TEXT);
        tf.setFont(new Font("Monospaced", Font.PLAIN, 12));
        tf.setBorder(new CompoundBorder(new LineBorder(BORDER, 1, true), new EmptyBorder(5, 8, 5, 8)));
        return tf;
    }

    private static void styleComboBox(JComboBox<String> cb) {
        cb.setBackground(BTN_DARK);
        cb.setForeground(TEXT);
        cb.setFont(new Font("SansSerif", Font.BOLD, 12));
        cb.setFocusable(false);
        cb.setBorder(new LineBorder(BORDER, 1, true));
        cb.setRenderer(new DefaultListCellRenderer() {
            private static final long serialVersionUID = 1L;
            @Override
            public Component getListCellRendererComponent(JList<?> list, Object value, int index,
                                                          boolean isSelected, boolean cellHasFocus) {
                JLabel lbl = (JLabel) super.getListCellRendererComponent(list, value, index, isSelected, cellHasFocus);
                lbl.setBackground(isSelected ? new Color(42, 68, 122) : BTN_DARK);
                lbl.setForeground(isSelected ? TEXT : TEXT);
                lbl.setBorder(new EmptyBorder(4, 8, 4, 8));
                return lbl;
            }
        });
    }

    private static JButton styledButton(String text, Color bg, Color fg) {
        return createDarkButton(text, bg, fg, 12, new Insets(6, 12, 6, 12));
    }

    private static JButton styledSmallButton(String text, Color bg, Color fg) {
        return createDarkButton(text, bg, fg, 11, new Insets(3, 9, 3, 9));
    }

    @SuppressWarnings("serial")
    private static JButton createDarkButton(String text, Color bg, Color fg, int fontSize, Insets pad) {
        JButton b = new JButton(text) {
            @Override
            protected void paintComponent(Graphics g) {
                Graphics2D g2 = (Graphics2D) g.create();
                g2.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
                boolean enabled = isEnabled();
                Color fill = !enabled ? new Color(25, 34, 52)
                        : getModel().isPressed() ? bg.darker()
                        : getModel().isRollover() ? bg.brighter()
                        : bg;
                Color stroke = !enabled ? BORDER : fg.darker();
                g2.setColor(fill);
                g2.fillRoundRect(0, 0, getWidth() - 1, getHeight() - 1, 8, 8);
                g2.setColor(stroke);
                g2.drawRoundRect(0, 0, getWidth() - 1, getHeight() - 1, 8, 8);
                g2.setFont(getFont());
                FontMetrics fm = g2.getFontMetrics();
                int tx = (getWidth() - fm.stringWidth(getText())) / 2;
                int ty = (getHeight() + fm.getAscent() - fm.getDescent()) / 2;
                g2.setColor(enabled ? fg : new Color(92, 108, 132));
                g2.drawString(getText(), tx, ty);
                g2.dispose();
            }
        };
        b.setFont(new Font("SansSerif", Font.BOLD, fontSize));
        b.setForeground(fg);
        b.setBackground(bg);
        b.setFocusPainted(false);
        b.setContentAreaFilled(false);
        b.setOpaque(false);
        b.setRolloverEnabled(true);
        b.setBorder(new EmptyBorder(pad));
        b.setCursor(Cursor.getPredefinedCursor(Cursor.HAND_CURSOR));
        return b;
    }

    @SuppressWarnings("serial")
    private static JToggleButton styledToggleButton(String text) {
        JToggleButton b = new JToggleButton(text) {
            @Override
            protected void paintComponent(Graphics g) {
                Graphics2D g2 = (Graphics2D) g.create();
                g2.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
                boolean enabled = isEnabled();
                Color fill = !enabled ? new Color(25, 34, 52) : getBackground();
                Color stroke = !enabled ? BORDER : (isSelected() ? getForeground() : BORDER);
                g2.setColor(fill);
                g2.fillRoundRect(0, 0, getWidth() - 1, getHeight() - 1, 8, 8);
                g2.setColor(stroke);
                g2.drawRoundRect(0, 0, getWidth() - 1, getHeight() - 1, 8, 8);
                g2.setFont(getFont());
                FontMetrics fm = g2.getFontMetrics();
                int tx = (getWidth() - fm.stringWidth(getText())) / 2;
                int ty = (getHeight() + fm.getAscent() - fm.getDescent()) / 2;
                g2.setColor(enabled ? getForeground() : new Color(92, 108, 132));
                g2.drawString(getText(), tx, ty);
                g2.dispose();
            }
        };
        b.setBackground(BTN_DARK);
        b.setForeground(MUTED);
        b.setFont(new Font("SansSerif", Font.BOLD, 11));
        b.setFocusPainted(false);
        b.setContentAreaFilled(false);
        b.setOpaque(false);
        b.setBorder(new EmptyBorder(6, 8, 6, 8));
        b.setCursor(Cursor.getPredefinedCursor(Cursor.HAND_CURSOR));
        return b;
    }

    private static void styleToggleState(JToggleButton b, boolean active, Color accent) {
        if (active) {
            b.setBackground(new Color(accent.getRed() / 4, accent.getGreen() / 4, accent.getBlue() / 4));
            b.setForeground(accent);
        } else {
            b.setBackground(BTN_DARK);
            b.setForeground(MUTED);
        }
        b.repaint();
    }

    private static double elapsedMs(long startNs) {
        return (System.nanoTime() - startNs) / 1_000_000.0;
    }

    private static void sleepQuiet(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    private static void deleteDirectoryQuietly(Path dir) {
        if (!Files.exists(dir)) return;
        try (var stream = Files.walk(dir)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }

    // --- Live Topology Canvas (3-node Triangle or 5-node Pentagon) ---
    @SuppressWarnings("serial")
    final class TopologyCanvas extends JPanel {
        TopologyCanvas() {
            setBackground(PANEL);
            setBorder(new LineBorder(BORDER, 1, true));
        }

        @Override
        protected void paintComponent(Graphics orig) {
            super.paintComponent(orig);
            Graphics2D g = (Graphics2D) orig.create();
            g.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
            g.setRenderingHint(RenderingHints.KEY_TEXT_ANTIALIASING, RenderingHints.VALUE_TEXT_ANTIALIAS_ON);

            int w = getWidth();
            int h = getHeight();
            int n = clusterSize;

            // Header bar inside canvas
            g.setFont(new Font("SansSerif", Font.BOLD, 11));
            g.setColor(MUTED);
            String title = clusterActive
                    ? String.format("LIVE CLUSTER TOPOLOGY  •  %d NODES  •  POLICY: %s", n, activePolicy)
                    : String.format("CLUSTER TOPOLOGY PREVIEW  •  %d NODES  •  OFFLINE", n);
            g.drawString(title, 16, 24);

            // Legend (top-right)
            drawLegend(g, w - 16, 20);

            // Compute node positions
            Point[] pos = computePositions(n, w, h);
            int cardW = (n == 3) ? 204 : 186;
            int cardH = (n == 3) ? 116 : 106;

            // Draw links first
            for (int i = 1; i <= n; i++) {
                for (int j = i + 1; j <= n; j++) {
                    drawLink(g, nodes[i], nodes[j], pos[i], pos[j]);
                }
            }

            // Draw node cards
            for (int i = 1; i <= n; i++) {
                drawNodeCard(g, nodes[i], pos[i].x, pos[i].y, cardW, cardH);
            }

            // Subtle footer note
            g.setFont(new Font("SansSerif", Font.PLAIN, 10));
            g.setColor(new Color(108, 126, 152));
            g.drawString("Polls live /status & /kv-dump on 127.0.0.1:19201-" + (BASE_PORT + n)
                    + "  •  Green = active leader link  •  Red dashed = partitioned peer link", 16, h - 12);
            g.dispose();
        }

        private void drawLegend(Graphics2D g, int rightX, int y) {
            g.setFont(new Font("SansSerif", Font.BOLD, 10));
            FontMetrics fm = g.getFontMetrics();
            String[] labels = {"LEADER", "FOLLOWER", "CANDIDATE", "PARTITION"};
            Color[] colors = {GREEN, BLUE, AMBER, RED};
            int x = rightX;
            for (int i = labels.length - 1; i >= 0; i--) {
                int tw = fm.stringWidth(labels[i]);
                x -= tw;
                g.setColor(MUTED);
                g.drawString(labels[i], x, y + 4);
                x -= 14;
                g.setColor(colors[i]);
                g.fillOval(x, y - 4, 8, 8);
                x -= 14;
            }
        }

        private Point[] computePositions(int n, int w, int h) {
            Point[] pos = new Point[n + 1];
            int cx = w / 2;
            int topPad = 46;
            int botPad = 32;
            int usableH = Math.max(200, h - topPad - botPad);
            int cy = topPad + usableH / 2 + (n == 3 ? 12 : 8);

            if (n == 3) {
                int rx = Math.max(135, Math.min(w / 3 - 15, 255));
                int ry = Math.max(85, Math.min(usableH / 2 - 66, 145));
                pos[1] = new Point(cx, cy - ry);
                pos[2] = new Point(cx - rx, cy + ry - 8);
                pos[3] = new Point(cx + rx, cy + ry - 8);
            } else {
                int rx = Math.max(175, Math.min(w / 2 - 115, 290));
                int ry = Math.max(120, Math.min(usableH / 2 - 62, 185));
                for (int i = 1; i <= 5; i++) {
                    double angle = -Math.PI / 2.0 + (i - 1) * (2.0 * Math.PI / 5.0);
                    pos[i] = new Point(
                            (int) Math.round(cx + rx * Math.cos(angle)),
                            (int) Math.round(cy + ry * Math.sin(angle))
                    );
                }
            }
            return pos;
        }

        private void drawLink(Graphics2D g, NodeState a, NodeState b, Point pa, Point pb) {
            boolean partitioned = dropPeersByNode.get(a.id).contains(b.id)
                    || dropPeersByNode.get(b.id).contains(a.id);

            boolean activeLeaderLink = !partitioned && a.reachable && b.reachable
                    && (("LEADER".equals(a.role) && "FOLLOWER".equals(b.role) && b.leaderId == a.id)
                    || ("LEADER".equals(b.role) && "FOLLOWER".equals(a.role) && a.leaderId == b.id));

            if (partitioned) {
                g.setColor(RED);
                g.setStroke(new BasicStroke(2.2f, BasicStroke.CAP_BUTT, BasicStroke.JOIN_MITER, 10f, new float[]{7f, 5f}, 0f));
                g.drawLine(pa.x, pa.y, pb.x, pb.y);
                int mx = (pa.x + pb.x) / 2;
                int my = (pa.y + pb.y) / 2;
                g.setColor(new Color(82, 25, 34));
                g.fillOval(mx - 9, my - 9, 18, 18);
                g.setColor(RED);
                g.setStroke(new BasicStroke(1.6f));
                g.drawOval(mx - 9, my - 9, 18, 18);
                g.drawLine(mx - 4, my - 4, mx + 4, my + 4);
                g.drawLine(mx - 4, my + 4, mx + 4, my - 4);
            } else if (activeLeaderLink) {
                g.setColor(new Color(65, 216, 167, 65));
                g.setStroke(new BasicStroke(6f));
                g.drawLine(pa.x, pa.y, pb.x, pb.y);
                g.setColor(GREEN);
                g.setStroke(new BasicStroke(2.4f));
                g.drawLine(pa.x, pa.y, pb.x, pb.y);
            } else if (a.reachable && b.reachable) {
                g.setColor(LINK_IDLE);
                g.setStroke(new BasicStroke(1.2f, BasicStroke.CAP_BUTT, BasicStroke.JOIN_MITER, 10f, new float[]{4f, 5f}, 0f));
                g.drawLine(pa.x, pa.y, pb.x, pb.y);
            } else {
                g.setColor(LINK_OFFLINE);
                g.setStroke(new BasicStroke(1.0f, BasicStroke.CAP_BUTT, BasicStroke.JOIN_MITER, 10f, new float[]{3f, 6f}, 0f));
                g.drawLine(pa.x, pa.y, pb.x, pb.y);
            }
        }

        private void drawNodeCard(Graphics2D g, NodeState st, int cx, int cy, int cw, int ch) {
            int x = cx - cw / 2;
            int y = cy - ch / 2;
            Color accent = roleColor(st.role);
            boolean isPartitioned = !dropPeersByNode.get(st.id).isEmpty();

            // Outer subtle glow for LEADER
            if ("LEADER".equals(st.role) && st.reachable) {
                g.setColor(new Color(65, 216, 167, 42));
                g.fill(new RoundRectangle2D.Float(x - 4, y - 4, cw + 8, ch + 8, 20, 20));
            }

            // Card fill & border
            g.setColor(CARD_BG);
            g.fill(new RoundRectangle2D.Float(x, y, cw, ch, 16, 16));
            g.setColor(isPartitioned && st.reachable ? RED : accent);
            g.setStroke(new BasicStroke("LEADER".equals(st.role) ? 2.4f : 1.7f));
            g.draw(new RoundRectangle2D.Float(x, y, cw, ch, 16, 16));

            // Row 1: Node ID + port (left) and Role Pill (right)
            g.setFont(new Font("SansSerif", Font.BOLD, 14));
            g.setColor(TEXT);
            g.drawString("NODE 0" + st.id, x + 12, y + 23);

            g.setFont(new Font("Monospaced", Font.PLAIN, 10));
            g.setColor(MUTED);
            g.drawString(":" + st.port, x + 76, y + 22);

            drawPill(g, st.role, x + cw - 10, y + 10, accent);

            // Divider line
            g.setColor(new Color(38, 52, 76));
            g.setStroke(new BasicStroke(1f));
            g.drawLine(x + 10, y + 32, x + cw - 10, y + 32);

            // Row 2: Term & Leader
            g.setFont(new Font("SansSerif", Font.BOLD, 11));
            g.setColor(TEXT);
            String termStr = st.reachable ? ("Term " + st.term) : "Term -";
            String ldrStr = st.reachable && st.leaderId > 0 ? ("Leader N" + st.leaderId) : "Leader -";
            g.drawString(termStr + "   •   " + ldrStr, x + 12, y + 51);

            // Row 3: Commit / Applied / LogLen
            g.setFont(new Font("Monospaced", Font.PLAIN, 11));
            g.setColor(BLUE);
            String calStr = st.reachable
                    ? String.format("C:%d  /  A:%d  /  L:%d", st.commitIndex, st.lastApplied, st.logLength)
                    : "C:-  /  A:-  /  L:-";
            g.drawString(calStr, x + 12, y + 72);

            // Row 4: Adaptive Policy Telemetry (D, f)
            g.setFont(new Font("Monospaced", Font.BOLD, 11));
            g.setColor(PURPLE);
            String telStr = st.reachable
                    ? String.format("D=%.0f ms   f=%d", st.estimateDMs, st.failureStreak)
                    : "D=- ms   f=-";
            g.drawString(telStr, x + 12, y + 93);

            // Small fault tag if partitioned or jitter/stall active
            if (st.reachable && (isPartitioned || jitterEnabled || stallEnabled)) {
                String tag = isPartitioned ? "PART" : (jitterEnabled && stallEnabled ? "J+S" : (jitterEnabled ? "JIT" : "STL"));
                Color tagColor = isPartitioned ? RED : AMBER;
                g.setFont(new Font("SansSerif", Font.BOLD, 9));
                FontMetrics fm = g.getFontMetrics();
                int tw = fm.stringWidth(tag) + 8;
                int tx = x + cw - tw - 10;
                int ty = y + 82;
                g.setColor(new Color(tagColor.getRed() / 4, tagColor.getGreen() / 4, tagColor.getBlue() / 4));
                g.fillRoundRect(tx, ty, tw, 15, 6, 6);
                g.setColor(tagColor);
                g.drawRoundRect(tx, ty, tw, 15, 6, 6);
                g.drawString(tag, tx + 4, ty + 11);
            }
        }

        private void drawPill(Graphics2D g, String text, int rightX, int topY, Color accent) {
            g.setFont(new Font("SansSerif", Font.BOLD, 9));
            FontMetrics fm = g.getFontMetrics();
            int pw = fm.stringWidth(text) + 12;
            int ph = 16;
            int px = rightX - pw;
            g.setColor(new Color(accent.getRed() / 5, accent.getGreen() / 5, accent.getBlue() / 5));
            g.fillRoundRect(px, topY, pw, ph, 10, 10);
            g.setColor(accent);
            g.setStroke(new BasicStroke(1f));
            g.drawRoundRect(px, topY, pw, ph, 10, 10);
            g.drawString(text, px + 6, topY + 11);
        }
    }

    // --- Minimal Zero-Dependency JSON Parser ---
    static final class MiniJson {
        private final String s;
        private int pos;

        private MiniJson(String s) {
            this.s = s == null ? "" : s;
            this.pos = 0;
        }

        @SuppressWarnings("unchecked")
        static Map<String, Object> parseObject(String json) {
            Object v = new MiniJson(json).parseValue();
            if (v instanceof Map<?, ?> m) return (Map<String, Object>) m;
            return Collections.emptyMap();
        }

        static Map<String, Object> parseObjectQuiet(String json) {
            try {
                return parseObject(json);
            } catch (Exception ex) {
                return Collections.emptyMap();
            }
        }

        static String getString(Map<String, Object> m, String key, String def) {
            Object v = m.get(key);
            return v == null ? def : String.valueOf(v);
        }

        static int getInt(Map<String, Object> m, String key, int def) {
            Object v = m.get(key);
            if (v instanceof Number n) return n.intValue();
            if (v instanceof String s) {
                try {
                    return Integer.parseInt(s);
                } catch (NumberFormatException ignored) {
                }
            }
            return def;
        }

        static long getLong(Map<String, Object> m, String key, long def) {
            Object v = m.get(key);
            if (v instanceof Number n) return n.longValue();
            if (v instanceof String s) {
                try {
                    return Long.parseLong(s);
                } catch (NumberFormatException ignored) {
                }
            }
            return def;
        }

        static double getDouble(Map<String, Object> m, String key, double def) {
            Object v = m.get(key);
            if (v instanceof Number n) return n.doubleValue();
            if (v instanceof String s) {
                try {
                    return Double.parseDouble(s);
                } catch (NumberFormatException ignored) {
                }
            }
            return def;
        }

        static boolean getBoolean(Map<String, Object> m, String key, boolean def) {
            Object v = m.get(key);
            if (v instanceof Boolean b) return b;
            if (v instanceof String s) return Boolean.parseBoolean(s);
            return def;
        }

        private void skipWs() {
            while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) pos++;
        }

        private Object parseValue() {
            skipWs();
            if (pos >= s.length()) return null;
            char c = s.charAt(pos);
            return switch (c) {
                case '{' -> parseObj();
                case '[' -> parseArr();
                case '"' -> parseStr();
                case 't', 'f' -> parseBool();
                case 'n' -> parseNull();
                default -> parseNum();
            };
        }

        private Map<String, Object> parseObj() {
            Map<String, Object> map = new LinkedHashMap<>();
            pos++; // '{'
            skipWs();
            if (pos < s.length() && s.charAt(pos) == '}') {
                pos++;
                return map;
            }
            while (pos < s.length()) {
                skipWs();
                if (pos >= s.length() || s.charAt(pos) != '"') break;
                String key = parseStr();
                skipWs();
                if (pos < s.length() && s.charAt(pos) == ':') pos++;
                Object val = parseValue();
                map.put(key, val);
                skipWs();
                if (pos < s.length() && s.charAt(pos) == ',') {
                    pos++;
                } else {
                    if (pos < s.length() && s.charAt(pos) == '}') pos++;
                    break;
                }
            }
            return map;
        }

        private List<Object> parseArr() {
            List<Object> list = new ArrayList<>();
            pos++; // '['
            skipWs();
            if (pos < s.length() && s.charAt(pos) == ']') {
                pos++;
                return list;
            }
            while (pos < s.length()) {
                list.add(parseValue());
                skipWs();
                if (pos < s.length() && s.charAt(pos) == ',') {
                    pos++;
                } else {
                    if (pos < s.length() && s.charAt(pos) == ']') pos++;
                    break;
                }
            }
            return list;
        }

        private String parseStr() {
            StringBuilder sb = new StringBuilder();
            pos++; // opening '"'
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') break;
                if (c == '\\' && pos < s.length()) {
                    char esc = s.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 <= s.length()) {
                                int code = Integer.parseInt(s.substring(pos, pos + 4), 16);
                                sb.append((char) code);
                                pos += 4;
                            }
                        }
                        default -> sb.append(esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            return sb.toString();
        }

        private Boolean parseBool() {
            if (s.startsWith("true", pos)) {
                pos += 4;
                return Boolean.TRUE;
            }
            if (s.startsWith("false", pos)) {
                pos += 5;
                return Boolean.FALSE;
            }
            return Boolean.FALSE;
        }

        private Object parseNull() {
            if (s.startsWith("null", pos)) pos += 4;
            return null;
        }

        private Number parseNum() {
            int start = pos;
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if ((c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') {
                    pos++;
                } else {
                    break;
                }
            }
            String token = s.substring(start, pos);
            if (token.isEmpty()) return 0;
            try {
                if (token.contains(".") || token.contains("e") || token.contains("E")) {
                    return Double.parseDouble(token);
                }
                return Long.parseLong(token);
            } catch (NumberFormatException ex) {
                return 0;
            }
        }
    }

    // --- Optional Automated Smoke Capture Mode (for verification & screenshots) ---
    private void runSmokeCapture(Path pngOutput) {
        runAsync(() -> {
            int exitCode = 1;
            try {
                runAutomatedReview3Demo();
                // Wait a moment for final poll to paint all converged states & KV table
                sleepQuiet(900);
                // Check if all 6 badges are green
                boolean allGreen = true;
                for (JLabel b : demoStepBadges) {
                    if (!GREEN.equals(b.getForeground())) {
                        allGreen = false;
                        break;
                    }
                }
                if (pngOutput != null) {
                    Files.createDirectories(pngOutput.getParent());
                    SwingUtilities.invokeAndWait(() -> {
                        Container cp = getContentPane();
                        BufferedImage img = new BufferedImage(cp.getWidth(), cp.getHeight(), BufferedImage.TYPE_INT_ARGB);
                        Graphics2D g2 = img.createGraphics();
                        cp.paint(g2);
                        g2.dispose();
                        try {
                            ImageIO.write(img, "png", pngOutput.toFile());
                        } catch (IOException ex) {
                            throw new RuntimeException(ex);
                        }
                    });
                    System.out.println("SMOKE_SCREENSHOT=" + pngOutput.toAbsolutePath());
                }
                System.out.println("SMOKE_DEMO_ALL_PASSED=" + allGreen);
                exitCode = allGreen ? 0 : 2;
            } catch (Exception ex) {
                ex.printStackTrace(System.err);
                exitCode = 3;
            } finally {
                poller.shutdownNow();
                stopCluster();
                actionExecutor.shutdownNow();
                final int code = exitCode;
                SwingUtilities.invokeLater(() -> {
                    dispose();
                    System.exit(code);
                });
            }
        });
    }

    public static void main(String[] args) {
        Path root = Path.of(".").toAbsolutePath().normalize();
        Path smokeScreenshot = null;
        boolean runSmoke = false;

        for (int i = 0; i < args.length; i++) {
            if ("--root".equals(args[i]) && i + 1 < args.length) {
                root = Path.of(args[++i]).toAbsolutePath().normalize();
            } else if ("--smoke-capture".equals(args[i]) && i + 1 < args.length) {
                runSmoke = true;
                smokeScreenshot = Path.of(args[++i]).toAbsolutePath().normalize();
            } else if (i == 0 && !args[i].startsWith("--")) {
                root = Path.of(args[i]).toAbsolutePath().normalize();
            }
        }

        final Path finalRoot = root;
        final boolean finalRunSmoke = runSmoke;
        final Path finalPng = smokeScreenshot;

        SwingUtilities.invokeLater(() -> {
            UIManager.put("ComboBox.background", BTN_DARK);
            UIManager.put("ComboBox.foreground", TEXT);
            UIManager.put("ComboBox.disabledBackground", new Color(25, 34, 52));
            UIManager.put("ComboBox.disabledForeground", MUTED);
            UIManager.put("ComboBox.selectionBackground", new Color(42, 68, 122));
            UIManager.put("ComboBox.selectionForeground", TEXT);
            UIManager.put("SplitPane.background", BG);
            UIManager.put("SplitPane.highlight", BG);
            UIManager.put("SplitPane.shadow", BG);
            UIManager.put("SplitPane.darkShadow", BG);
            UIManager.put("SplitPaneDivider.border", BorderFactory.createEmptyBorder());
            RaftObservatory frame = new RaftObservatory(finalRoot);
            frame.setVisible(true);
            if (finalRunSmoke) {
                frame.runSmokeCapture(finalPng);
            }
        });
    }
}
