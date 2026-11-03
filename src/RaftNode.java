import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** Review-2 Raft leader election demonstration (no replicated key/value log). */
public final class RaftNode {
    private final int id, port;
    private final Map<Integer,Integer> peers = new LinkedHashMap<>();
    private final Path stateFile;
    private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(2);
    private final ExecutorService network = Executors.newFixedThreadPool(6);
    private final Random random = new Random();
    private String role = "FOLLOWER";
    private int term, votedFor = -1, leader = -1;
    private long electionDeadline;
    private final Set<Integer> votes = new HashSet<>();

    RaftNode(int id, int port, String spec, String dataDir) throws Exception {
        this.id=id; this.port=port;
        for (String entry: spec.split(",")) {
            String[] p=entry.split(":");
            int peerId=Integer.parseInt(p[0]);
            if (peerId!=id) peers.put(peerId,Integer.parseInt(p[1]));
        }
        stateFile=Paths.get(dataDir,"raft-state.properties");
        Files.createDirectories(stateFile.getParent());
        if (Files.exists(stateFile)) {
            Properties p=new Properties();
            try(InputStream in=Files.newInputStream(stateFile)){p.load(in);}
            term=Integer.parseInt(p.getProperty("term","0"));
            votedFor=Integer.parseInt(p.getProperty("vote","-1"));
        }
        resetElectionTimer();
    }
    private synchronized void resetElectionTimer() {
        electionDeadline=System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(900+random.nextInt(900));
    }
    private synchronized void save() throws Exception {
        Properties p=new Properties();
        p.setProperty("term",String.valueOf(term));
        p.setProperty("vote",String.valueOf(votedFor));
        Path tmp=stateFile.resolveSibling("raft-state.tmp");
        try(FileOutputStream out=new FileOutputStream(tmp.toFile())) {
            p.store(out,"Raft election metadata");out.getFD().sync();
        }
        try {Files.move(tmp,stateFile,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);}
        catch(AtomicMoveNotSupportedException ex){Files.move(tmp,stateFile,StandardCopyOption.REPLACE_EXISTING);}
    }
    private synchronized void stepDown(int newTerm) throws Exception {
        if(newTerm>term){term=newTerm;votedFor=-1;save();}
        role="FOLLOWER";leader=-1;votes.clear();resetElectionTimer();
    }
    private synchronized void log(String event) {
        System.out.println(System.currentTimeMillis()+" id="+id+" role="+role+" term="+term+" leader="+leader+" EVENT="+event);
    }
    private synchronized String status(){return "id="+id+" role="+role+" term="+term+" leader="+leader+" votedFor="+votedFor;}
    private synchronized void election() throws Exception {
        if(role.equals("LEADER") || System.nanoTime()<electionDeadline)return;
        role="CANDIDATE";term++;votedFor=id;save();leader=-1;
        votes.clear();votes.add(id);resetElectionTimer();
        final int campaign=term;
        log("ELECTION_START");
        if(votes.size()>(peers.size()+1)/2){becomeLeader();return;}
        for(Map.Entry<Integer,Integer> peer:peers.entrySet()){
            final int peerId=peer.getKey(), peerPort=peer.getValue();
            network.execute(()->{
                try {
                    Map<String,String> reply=parse(post(peerPort,"/vote","term="+campaign+"&candidate="+id+"&lastLogIndex=0&lastLogTerm=0"));
                    int theirTerm=Integer.parseInt(reply.getOrDefault("term","0"));
                    synchronized(this){
                        if(theirTerm>term){stepDown(theirTerm);log("HIGHER_TERM");return;}
                        if(role.equals("CANDIDATE") && term==campaign && theirTerm==campaign &&
                           "true".equals(reply.get("granted")) && votes.add(peerId) &&
                           votes.size()>(peers.size()+1)/2)becomeLeader();
                    }
                }catch(Exception ex){ /* unavailable peer; retry next election */ }
            });
        }
    }
    private synchronized void becomeLeader(){
        role="LEADER";leader=id;log("LEADER_ELECTED");
        sendHeartbeats();
    }
    private synchronized String vote(Map<String,String> args) throws Exception {
        int requestTerm=Integer.parseInt(args.get("term"));
        int candidate=Integer.parseInt(args.get("candidate"));
        if(requestTerm>term)stepDown(requestTerm);
        boolean grant=requestTerm==term && (votedFor==-1 || votedFor==candidate) &&
            "0".equals(args.getOrDefault("lastLogIndex","0")) &&
            "0".equals(args.getOrDefault("lastLogTerm","0"));
        if(grant){votedFor=candidate;save();role="FOLLOWER";leader=-1;resetElectionTimer();log("VOTE_GRANTED_TO_"+candidate);}
        return "term="+term+"&granted="+grant;
    }
    private synchronized String append(Map<String,String> args) throws Exception {
        int requestTerm=Integer.parseInt(args.get("term"));
        int sender=Integer.parseInt(args.get("leader"));
        if(requestTerm>term)stepDown(requestTerm);
        boolean accept=requestTerm==term;
        if(accept){
            boolean changed=leader!=sender || !role.equals("FOLLOWER");
            role="FOLLOWER";leader=sender;votes.clear();resetElectionTimer();
            if(changed)log("HEARTBEAT_FROM_"+sender);
        }
        return "term="+term+"&success="+accept;
    }
    private synchronized void sendHeartbeats(){
        if(!role.equals("LEADER"))return;
        final int currentTerm=term;
        for(int peerPort:peers.values())network.execute(()->{
            try{
                Map<String,String> reply=parse(post(peerPort,"/append","term="+currentTerm+"&leader="+id));
                int theirTerm=Integer.parseInt(reply.getOrDefault("term","0"));
                synchronized(this){if(theirTerm>term){stepDown(theirTerm);log("HIGHER_TERM");}}
            }catch(Exception ex){ /* peer may be offline */ }
        });
    }
    private void tick(){
        try{
            synchronized(this){
                if(role.equals("LEADER"))sendHeartbeats();
                else if(System.nanoTime()>=electionDeadline)election();
            }
        }catch(Throwable ex){System.err.println("TICK_ERROR "+ex);ex.printStackTrace();}
    }
    private static Map<String,String> parse(String s){
        Map<String,String> m=new HashMap<>();
        for(String p:s.split("&")){String[] v=p.split("=",2);if(v.length==2)m.put(v[0],v[1]);}
        return m;
    }
    private static String post(int port,String path,String body)throws Exception{
        HttpURLConnection c=(HttpURLConnection)URI.create("http://127.0.0.1:"+port+path).toURL().openConnection();
        try{
            c.setRequestMethod("POST");c.setConnectTimeout(500);c.setReadTimeout(500);c.setDoOutput(true);
            try(OutputStream out=c.getOutputStream()){out.write(body.getBytes(StandardCharsets.UTF_8));}
            try(InputStream in=c.getInputStream()){return new String(in.readAllBytes(),StandardCharsets.UTF_8);}
        }finally{c.disconnect();}
    }
    private void handle(HttpExchange exchange,boolean isVote){
        try{
            if(!exchange.getRequestMethod().equals("POST")){respond(exchange,"method_not_allowed");return;}
            String body=new String(exchange.getRequestBody().readAllBytes(),StandardCharsets.UTF_8);
            respond(exchange,isVote?vote(parse(body)):append(parse(body)));
        }catch(Exception ex){
            System.err.println("RPC_ERROR "+ex);
            try{respond(exchange,"error="+ex.getClass().getSimpleName());}catch(IOException ignored){}
        }
    }
    private static void respond(HttpExchange x,String body)throws IOException{
        byte[] b=body.getBytes(StandardCharsets.UTF_8);
        x.sendResponseHeaders(200,b.length);
        try(OutputStream out=x.getResponseBody()){out.write(b);}
    }
    private void start()throws Exception{
        HttpServer server=HttpServer.create(new InetSocketAddress("127.0.0.1",port),0);
        server.createContext("/status",x->respond(x,status()));
        server.createContext("/vote",x->handle(x,true));
        server.createContext("/append",x->handle(x,false));
        server.setExecutor(Executors.newCachedThreadPool());server.start();
        // Independent watchdog prevents a delayed heartbeat task from suppressing elections.
        timer.scheduleAtFixedRate(this::tick,150,100,TimeUnit.MILLISECONDS);
        timer.scheduleAtFixedRate(this::tick,200,137,TimeUnit.MILLISECONDS);
        log("STARTED");
    }
    public static void main(String[] args)throws Exception{
        if(args.length!=4){System.err.println("Usage: java RaftNode <id> <port> <peers> <data-directory>");System.exit(2);}
        new RaftNode(Integer.parseInt(args[0]),Integer.parseInt(args[1]),args[2],args[3]).start();
    }
}
