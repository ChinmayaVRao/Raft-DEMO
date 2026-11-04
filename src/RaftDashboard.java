import javax.swing.*;
import javax.swing.border.EmptyBorder;
import java.awt.*;
import java.awt.event.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.List;

/** Dependency-free Java 17 desktop viewer for demo_test.py. */
public final class RaftDashboard extends JFrame {
    static final Color BG=new Color(14,20,34), PANEL=new Color(23,33,51), TEXT=new Color(232,239,249),
        MUTED=new Color(149,167,192), GREEN=new Color(65,216,167), BLUE=new Color(94,166,255),
        AMBER=new Color(255,194,92), RED=new Color(255,114,126);
    final Path root;
    final Node[] nodes={new Node(1),new Node(2),new Node(3)};
    final JLabel state=new JLabel("READY TO RUN"), summary=new JLabel("Run the demo to observe the cluster."),
        initial=new JLabel("01   Initial election     Waiting"), failover=new JLabel("02   Leader failover     Waiting"),
        quorum=new JLabel("03   Quorum safety     Waiting");
    final JTextArea log=new JTextArea();
    final JButton run=new JButton("Run demonstration"), saved=new JButton("Load saved results");
    final Cluster cluster=new Cluster();
    final List<String> transcript=new ArrayList<>();
    boolean running=false, passed=false, failed=false;
    int checks=0;
    static class Node {
        final int id; String role="OFFLINE",term="-",leader="-",vote="-";
        Node(int id){this.id=id;}
        void offline(){role="OFFLINE";term=leader=vote="-";}
    }
    RaftDashboard(Path root) {
        super("Raft Observatory | Election demonstration");this.root=root;
        setDefaultCloseOperation(DO_NOTHING_ON_CLOSE);
        addWindowListener(new WindowAdapter(){public void windowClosing(WindowEvent e){
            if(running){JOptionPane.showMessageDialog(RaftDashboard.this,"The demonstration is running. It will finish and clean up its nodes shortly.");}
            else dispose();
        }});
        JPanel content=new JPanel(new BorderLayout(0,20));content.setBackground(BG);content.setBorder(new EmptyBorder(26,30,24,30));setContentPane(content);
        JPanel header=panel(new BorderLayout());
        JLabel title=label("RAFT / OBSERVATORY",26,TEXT);header.add(title,BorderLayout.NORTH);
        header.add(label("Leader election  /  Failover  /  Majority quorum",14,MUTED),BorderLayout.CENTER);
        JPanel controls=panel(new FlowLayout(FlowLayout.RIGHT,10,0));controls.add(saved);controls.add(run);header.add(controls,BorderLayout.EAST);
        content.add(header,BorderLayout.NORTH);
        JPanel center=panel(new BorderLayout(20,16));content.add(center,BorderLayout.CENTER);
        JPanel top=panel(new BorderLayout(0,10));state.setFont(new Font("SansSerif",Font.BOLD,16));state.setForeground(BLUE);
        summary.setForeground(MUTED);top.add(state,BorderLayout.NORTH);top.add(summary,BorderLayout.SOUTH);center.add(top,BorderLayout.NORTH);
        cluster.setPreferredSize(new Dimension(740,360));center.add(cluster,BorderLayout.CENTER);
        JPanel tests=new JPanel(new GridLayout(3,1,0,12));tests.setBackground(PANEL);tests.setBorder(new EmptyBorder(22,20,22,20));
        for(JLabel l:List.of(initial,failover,quorum)){l.setForeground(MUTED);l.setFont(new Font("SansSerif",Font.BOLD,13));tests.add(l);}center.add(tests,BorderLayout.EAST);
        log.setEditable(false);log.setBackground(PANEL);log.setForeground(TEXT);log.setFont(new Font("Monospaced",Font.PLAIN,12));log.setMargin(new Insets(12,12,12,12));
        JScrollPane scroll=new JScrollPane(log);scroll.setBorder(BorderFactory.createLineBorder(PANEL));scroll.setPreferredSize(new Dimension(900,190));
        JPanel bottom=panel(new BorderLayout(0,10));bottom.add(label("EVENT TIMELINE",12,MUTED),BorderLayout.NORTH);bottom.add(scroll,BorderLayout.CENTER);
        bottom.add(label("Election + heartbeat prototype. Links show observed leader relationships, not captured network packets. No log replication.",12,MUTED),BorderLayout.SOUTH);content.add(bottom,BorderLayout.SOUTH);
        run.addActionListener(e->start());saved.addActionListener(e->load());
        setMinimumSize(new Dimension(1050,720));setSize(1200,800);setLocationRelativeTo(null);
    }
    static JPanel panel(LayoutManager layout){JPanel p=new JPanel(layout);p.setOpaque(false);return p;}
    static JLabel label(String s,int size,Color color){JLabel l=new JLabel(s);l.setFont(new Font("SansSerif",Font.PLAIN,size));l.setForeground(color);return l;}
    static Color color(String role){return switch(role){case "LEADER"->GREEN;case "FOLLOWER"->BLUE;case "CANDIDATE"->AMBER;default->MUTED;};}
    void reset(){
        for(Node n:nodes)n.offline();log.setText("");transcript.clear();passed=failed=false;checks=0;
        initial.setText("01   Initial election     Waiting");failover.setText("02   Leader failover     Waiting");quorum.setText("03   Quorum safety     Waiting");
        for(JLabel l:List.of(initial,failover,quorum))l.setForeground(MUTED);cluster.repaint();
    }
    static Map<String,String> fields(String line){Map<String,String> m=new HashMap<>();for(String v:line.split("\\s+")){String[] p=v.split("=",2);if(p.length==2)m.put(p[0],p[1]);}return m;}
    void accept(String line){
        transcript.add(line);
        if(line.startsWith("SNAPSHOT ")){
            Map<String,String> m=fields(line);try{int id=Integer.parseInt(m.getOrDefault("id","0"));if(id>=1&&id<=3){Node n=nodes[id-1];n.role=m.getOrDefault("role","OFFLINE");n.term=m.getOrDefault("term","-");n.leader=m.getOrDefault("leader","-");n.vote=m.getOrDefault("votedFor","-");}}catch(NumberFormatException ignored){}
            cluster.repaint();return;
        }
        log.append(line+"\n");log.setCaretPosition(log.getDocument().getLength());
        if(line.contains("PASS initial unique leader:")){initial.setText("01   Initial election     PASS");initial.setForeground(GREEN);checks++;summary.setText("A unique leader was elected. Next: stop the leader.");}
        if(line.contains("Killed leader node"))summary.setText("Leader stopped. The remaining nodes are electing a replacement.");
        if(line.contains("PASS reelection:")){failover.setText("02   Leader failover     PASS");failover.setForeground(GREEN);checks++;summary.setText("Replacement leader elected. Next: isolate one node.");}
        if(line.contains("PASS isolated node")){quorum.setText("03   Quorum safety     PASS");quorum.setForeground(GREEN);checks++;summary.setText("The isolated node cannot become leader without a majority.");}
        if(line.contains("ALL DEMONSTRATION ASSERTIONS PASSED"))passed=true;
        if(line.matches(".*\\bFAIL\\b.*")){failed=true;state.setText("DEMONSTRATION FAILED");state.setForeground(RED);}
    }
    void start(){
        reset();running=true;run.setEnabled(false);saved.setEnabled(false);state.setText("LIVE / DEMONSTRATION RUNNING");state.setForeground(BLUE);summary.setText("Compiling and starting three nodes on ports 19101–19103...");
        new SwingWorker<Integer,String>(){
            protected Integer doInBackground()throws Exception{
                String python=System.getenv().getOrDefault("RAFT_PYTHON","python");
                ProcessBuilder pb=new ProcessBuilder(python,"-u",root.resolve("demo_test.py").toString(),"--dashboard").directory(root.toFile()).redirectErrorStream(true);
                // Use this dashboard's JDK for the Python harness, avoiding stale PATH shims.
                pb.environment().put("PATH",Path.of(System.getProperty("java.home"),"bin")+File.pathSeparator+pb.environment().getOrDefault("PATH",""));
                Process p=pb.start();
                try(BufferedReader r=new BufferedReader(new InputStreamReader(p.getInputStream(),StandardCharsets.UTF_8))){String line;while((line=r.readLine())!=null)publish(line);}
                return p.waitFor();
            }
            protected void process(List<String> lines){for(String line:lines)accept(line);}
            protected void done(){
                try{int exit=get();if(exit!=0||!passed||failed)throw new IOException("Demo exited with code "+exit+". See the event timeline.");
                    state.setText("COMPLETE / ALL 3 CHECKS PASSED");state.setForeground(GREEN);
                    summary.setText("Final observed state below. Demo processes have been stopped; this is no longer live.");
                }catch(Exception ex){failed=true;state.setText("RUN FAILED");state.setForeground(RED);summary.setText("Check Python / JDK availability and the event timeline.");accept("Dashboard error: "+ex.getMessage());}
                running=false;run.setEnabled(true);saved.setEnabled(true);
                try{Files.createDirectories(root.resolve("evidence"));Files.write(root.resolve("evidence/dashboard-stream.txt"),transcript,StandardCharsets.UTF_8);}catch(IOException ex){log.append("Could not save dashboard stream: "+ex.getMessage()+"\n");}
                cluster.repaint();
            }
        }.execute();
    }
    void load(){
        JFileChooser chooser=new JFileChooser(root.resolve("evidence").toFile());chooser.setDialogTitle("Open demo-results.txt or dashboard-stream.txt");
        if(chooser.showOpenDialog(this)!=JFileChooser.APPROVE_OPTION)return;
        try{List<String> lines=Files.readAllLines(chooser.getSelectedFile().toPath(),StandardCharsets.UTF_8);reset();for(String line:lines)accept(line);
            state.setText("SAVED RESULTS / "+(failed?"FAILED":passed?"PASSED":"INCOMPLETE"));state.setForeground(failed?RED:passed?GREEN:AMBER);
            summary.setText("Historical record: "+chooser.getSelectedFile().getName()+". Node details require a dashboard stream; no live connection.");cluster.repaint();
        }catch(IOException ex){JOptionPane.showMessageDialog(this,ex.getMessage(),"Cannot load results",JOptionPane.ERROR_MESSAGE);}
    }
    final class Cluster extends JPanel {
        Cluster(){setBackground(PANEL);}
        protected void paintComponent(Graphics original){super.paintComponent(original);Graphics2D g=(Graphics2D)original.create();g.setRenderingHint(RenderingHints.KEY_ANTIALIASING,RenderingHints.VALUE_ANTIALIAS_ON);
            int w=getWidth(),h=getHeight();Point[] pos={new Point(w/2,92),new Point(w/4,h-90),new Point(3*w/4,h-90)};
            g.setFont(new Font("SansSerif",Font.BOLD,11));g.setColor(MUTED);g.drawString(running?"LIVE NODE OBSERVATIONS":"CLUSTER / LAST OBSERVATION",18,24);
            for(int i=0;i<3;i++)for(int j=i+1;j<3;j++){
                Node a=nodes[i],b=nodes[j];boolean active=(a.role.equals("LEADER")&&b.leader.equals(""+a.id)&&!b.role.equals("OFFLINE"))||(b.role.equals("LEADER")&&a.leader.equals(""+b.id)&&!a.role.equals("OFFLINE"));
                g.setColor(active?GREEN:new Color(53,68,89));g.setStroke(active?new BasicStroke(2):new BasicStroke(1,0,0,1,new float[]{5,6},0));g.drawLine(pos[i].x,pos[i].y,pos[j].x,pos[j].y);
            }
            for(int i=0;i<3;i++){
                Node n=nodes[i];int x=pos[i].x,y=pos[i].y;Color c=color(n.role);
                g.setColor(PANEL);g.fillRoundRect(x-85,y-49,170,111,18,18);g.setColor(c);g.setStroke(new BasicStroke(2));g.drawRoundRect(x-85,y-49,170,111,18,18);
                centered(g,"NODE 0"+n.id,x,y-24,16,TEXT);centered(g,n.role,x,y-3,12,c);centered(g,"Term "+n.term+"   |   Vote "+n.vote,x,y+18,11,MUTED);centered(g,"127.0.0.1:"+(19100+n.id),x,y+40,10,MUTED);
            }
            g.dispose();
        }
        void centered(Graphics2D g,String s,int x,int y,int size,Color color){g.setFont(new Font("SansSerif",Font.BOLD,size));g.setColor(color);g.drawString(s,x-g.getFontMetrics().stringWidth(s)/2,y);}
    }
    public static void main(String[] args){
        Path root=Path.of(args.length>0?args[0]:".").toAbsolutePath().normalize();
        if(!Files.isRegularFile(root.resolve("demo_test.py"))){System.err.println("Run from the Raft-DEMO folder or pass its path as the first argument.");System.exit(2);}
        SwingUtilities.invokeLater(()->new RaftDashboard(root).setVisible(true));
    }
}
