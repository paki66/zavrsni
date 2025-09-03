package hr.unipu.fipu;

import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class RaftNode {
    private final String nodeId;
    private final int port;
    private final List<String> peers;
    private final Map<String, Integer> peerPorts;
    private final PersistentState persistentState;
    
    private RaftState state = RaftState.FOLLOWER;
    private int currentTerm = 0;
    private String votedFor = null;
    private List<LogEntry> log = new ArrayList<>();
    private int commitIndex = 0;
    private int lastApplied = 0;
    
    private final Map<String, Integer> nextIndex = new HashMap<>();
    private final Map<String, Integer> matchIndex = new HashMap<>();
    
    private ServerSocket serverSocket;
    private final ExecutorService executor;
    private final ScheduledExecutorService scheduler;
    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;
    
    private final Random random = new Random();
    private static final int ELECTION_TIMEOUT_MIN = 150;
    private static final int ELECTION_TIMEOUT_MAX = 300;
    private static final int HEARTBEAT_INTERVAL = 50;
    
    private final AtomicInteger votesReceived = new AtomicInteger(0);
    
    public RaftNode(String nodeId, int port, List<String> peers, Map<String, Integer> peerPorts) {
        this.nodeId = nodeId;
        this.port = port;
        this.peers = new ArrayList<>(peers);
        this.peerPorts = new HashMap<>(peerPorts);
        this.persistentState = new PersistentState(nodeId);
        this.executor = Executors.newCachedThreadPool();
        this.scheduler = Executors.newScheduledThreadPool(2);
        
        loadPersistedState();
    }
    
    private void loadPersistedState() {
        PersistentState.StateData stateData = persistentState.loadState();
        this.currentTerm = stateData.getCurrentTerm();
        this.votedFor = stateData.getVotedFor();
        this.log = persistentState.loadLog();
    }
    
    private void persistState() {
        persistentState.saveState(currentTerm, votedFor);
        persistentState.saveLog(log);
    }
    
    public void start() throws IOException {
        serverSocket = new ServerSocket(port);
        System.out.println("Raft node " + nodeId + " started on port " + port);
        
        resetElectionTimer();
        
        executor.submit(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    executor.submit(() -> handleConnection(clientSocket));
                } catch (IOException e) {
                    if (!serverSocket.isClosed()) {
                        e.printStackTrace();
                    }
                    break;
                }
            }
        });
    }
    
    public void stop() {
        try {
            if (serverSocket != null) serverSocket.close();
            if (electionTimer != null) electionTimer.cancel(true);
            if (heartbeatTimer != null) heartbeatTimer.cancel(true);
            executor.shutdown();
            scheduler.shutdown();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
    
    private void handleConnection(Socket socket) {
        try (ObjectInputStream in = new ObjectInputStream(socket.getInputStream());
             ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream())) {
            
            RaftMessage message = (RaftMessage) in.readObject();
            RaftMessage response = processMessage(message);
            
            if (response != null) {
                out.writeObject(response);
            }
            
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            try {
                socket.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }
    
    private synchronized RaftMessage processMessage(RaftMessage message) {
        if (message.getTerm() > currentTerm) {
            currentTerm = message.getTerm();
            votedFor = null;
            convertToFollower();
            persistState();
        }
        
        if (message instanceof RaftMessage.RequestVote) {
            return handleRequestVote((RaftMessage.RequestVote) message);
        } else if (message instanceof RaftMessage.AppendEntries) {
            return handleAppendEntries((RaftMessage.AppendEntries) message);
        }
        
        return null;
    }
    
    private RaftMessage.RequestVoteResponse handleRequestVote(RaftMessage.RequestVote request) {
        boolean voteGranted = false;
        
        if (request.getTerm() >= currentTerm) {
            if (votedFor == null || votedFor.equals(request.getCandidateId())) {
                int lastLogIndex = log.size() - 1;
                int lastLogTerm = log.get(lastLogIndex).getTerm();
                
                if (request.getLastLogTerm() > lastLogTerm || 
                    (request.getLastLogTerm() == lastLogTerm && request.getLastLogIndex() >= lastLogIndex)) {
                    votedFor = request.getCandidateId();
                    voteGranted = true;
                    resetElectionTimer();
                    persistState();
                }
            }
        }
        
        return new RaftMessage.RequestVoteResponse(currentTerm, nodeId, voteGranted);
    }
    
    private RaftMessage.AppendEntriesResponse handleAppendEntries(RaftMessage.AppendEntries request) {
        resetElectionTimer();
        
        if (request.getTerm() >= currentTerm) {
            convertToFollower();
            
            if (request.getPrevLogIndex() >= log.size() || 
                log.get(request.getPrevLogIndex()).getTerm() != request.getPrevLogTerm()) {
                return new RaftMessage.AppendEntriesResponse(currentTerm, nodeId, false, 0);
            }
            
            if (!request.isHeartbeat()) {
                int index = request.getPrevLogIndex() + 1;
                for (LogEntry entry : request.getEntries()) {
                    if (index < log.size()) {
                        if (log.get(index).getTerm() != entry.getTerm()) {
                            log = log.subList(0, index);
                            log.add(entry);
                        }
                    } else {
                        log.add(entry);
                    }
                    index++;
                }
            }
            
            if (request.getLeaderCommit() > commitIndex) {
                commitIndex = Math.min(request.getLeaderCommit(), log.size() - 1);
            }
            
            return new RaftMessage.AppendEntriesResponse(currentTerm, nodeId, true, log.size() - 1);
        }
        
        return new RaftMessage.AppendEntriesResponse(currentTerm, nodeId, false, 0);
    }
    
    private void resetElectionTimer() {
        if (electionTimer != null) {
            electionTimer.cancel(true);
        }
        
        int timeout = ELECTION_TIMEOUT_MIN + random.nextInt(ELECTION_TIMEOUT_MAX - ELECTION_TIMEOUT_MIN);
        electionTimer = scheduler.schedule(this::startElection, timeout, TimeUnit.MILLISECONDS);
    }
    
    private synchronized void startElection() {
        if (state == RaftState.LEADER) {
            return;
        }
        
        state = RaftState.CANDIDATE;
        currentTerm++;
        votedFor = nodeId;
        votesReceived.set(1);
        persistState();
        
        System.out.println("Node " + nodeId + " starting election for term " + currentTerm);
        
        resetElectionTimer();
        
        int lastLogIndex = log.size() - 1;
        int lastLogTerm = log.get(lastLogIndex).getTerm();
        
        for (String peer : peers) {
            executor.submit(() -> {
                RaftMessage.RequestVote request = new RaftMessage.RequestVote(
                    currentTerm, nodeId, lastLogIndex, lastLogTerm);
                
                RaftMessage.RequestVoteResponse response = sendRequestVote(peer, request);
                if (response != null) {
                    processVoteResponse(response);
                }
            });
        }
    }
    
    private synchronized void processVoteResponse(RaftMessage.RequestVoteResponse response) {
        if (response.getTerm() > currentTerm) {
            currentTerm = response.getTerm();
            convertToFollower();
            persistState();
            return;
        }
        
        if (state == RaftState.CANDIDATE && response.getTerm() == currentTerm && response.isVoteGranted()) {
            int votes = votesReceived.incrementAndGet();
            if (votes > (peers.size() + 1) / 2) {
                becomeLeader();
            }
        }
    }
    
    private void becomeLeader() {
        state = RaftState.LEADER;
        System.out.println("Node " + nodeId + " became leader for term " + currentTerm);
        
        if (electionTimer != null) {
            electionTimer.cancel(true);
        }
        
        for (String peer : peers) {
            nextIndex.put(peer, log.size());
            matchIndex.put(peer, 0);
        }
        
        sendHeartbeats();
        heartbeatTimer = scheduler.scheduleAtFixedRate(
            this::sendHeartbeats, HEARTBEAT_INTERVAL, HEARTBEAT_INTERVAL, TimeUnit.MILLISECONDS);
    }
    
    private void convertToFollower() {
        state = RaftState.FOLLOWER;
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(true);
        }
        resetElectionTimer();
    }
    
    private void sendHeartbeats() {
        if (state != RaftState.LEADER) {
            return;
        }
        
        for (String peer : peers) {
            executor.submit(() -> {
                int prevLogIndex = nextIndex.get(peer) - 1;
                int prevLogTerm = log.get(prevLogIndex).getTerm();
                
                RaftMessage.AppendEntries heartbeat = new RaftMessage.AppendEntries(
                    currentTerm, nodeId, prevLogIndex, prevLogTerm, 
                    new ArrayList<>(), commitIndex);
                
                sendAppendEntries(peer, heartbeat);
            });
        }
    }
    
    private RaftMessage.RequestVoteResponse sendRequestVote(String peer, RaftMessage.RequestVote request) {
        try {
            Integer peerPort = peerPorts.get(peer);
            if (peerPort == null) return null;
            
            Socket socket = new Socket("localhost", peerPort);
            ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
            ObjectInputStream in = new ObjectInputStream(socket.getInputStream());
            
            out.writeObject(request);
            RaftMessage.RequestVoteResponse response = (RaftMessage.RequestVoteResponse) in.readObject();
            
            socket.close();
            return response;
        } catch (Exception e) {
            return null;
        }
    }
    
    private RaftMessage.AppendEntriesResponse sendAppendEntries(String peer, RaftMessage.AppendEntries request) {
        try {
            Integer peerPort = peerPorts.get(peer);
            if (peerPort == null) return null;
            
            Socket socket = new Socket("localhost", peerPort);
            ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
            ObjectInputStream in = new ObjectInputStream(socket.getInputStream());
            
            out.writeObject(request);
            RaftMessage.AppendEntriesResponse response = (RaftMessage.AppendEntriesResponse) in.readObject();
            
            socket.close();
            return response;
        } catch (Exception e) {
            return null;
        }
    }
    
    public synchronized void addLogEntry(String command) {
        if (state != RaftState.LEADER) {
            System.out.println("Only leader can add log entries");
            return;
        }
        
        LogEntry entry = new LogEntry(currentTerm, command, log.size());
        log.add(entry);
        persistState();
        System.out.println("Added log entry: " + entry);
    }
    
    public RaftState getState() {
        return state;
    }
    
    public int getCurrentTerm() {
        return currentTerm;
    }
    
    public String getNodeId() {
        return nodeId;
    }
    
    public List<LogEntry> getLog() {
        return new ArrayList<>(log);
    }
}