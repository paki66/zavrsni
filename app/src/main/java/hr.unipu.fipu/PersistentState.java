package hr.unipu.fipu;

import java.io.*;
import java.util.ArrayList;
import java.util.List;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class PersistentState {
    private final String nodeId;
    private final File stateFile;
    private final File logFile;
    private final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    
    public PersistentState(String nodeId) {
        this.nodeId = nodeId;
        this.stateFile = new File("raft_state_" + nodeId + ".txt");
        this.logFile = new File("raft_log_" + nodeId + ".txt");
    }
    
    public void saveState(int currentTerm, String votedFor) {
        try (PrintWriter writer = new PrintWriter(new FileWriter(stateFile))) {
            writer.println("# Raft State for Node: " + nodeId);
            writer.println("# Generated at: " + LocalDateTime.now().format(formatter));
            writer.println("");
            writer.println("currentTerm=" + currentTerm);
            writer.println("votedFor=" + (votedFor != null ? votedFor : "null"));
        } catch (IOException e) {
            System.err.println("Failed to save state: " + e.getMessage());
        }
    }
    
    public StateData loadState() {
        if (!stateFile.exists()) {
            return new StateData(0, null);
        }
        
        try (BufferedReader reader = new BufferedReader(new FileReader(stateFile))) {
            int currentTerm = 0;
            String votedFor = null;
            
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (line.startsWith("#") || line.isEmpty()) {
                    continue;
                }
                
                if (line.startsWith("currentTerm=")) {
                    currentTerm = Integer.parseInt(line.substring("currentTerm=".length()));
                } else if (line.startsWith("votedFor=")) {
                    String value = line.substring("votedFor=".length());
                    votedFor = "null".equals(value) ? null : value;
                }
            }
            
            return new StateData(currentTerm, votedFor);
        } catch (Exception e) {
            System.err.println("Failed to load state: " + e.getMessage());
            return new StateData(0, null);
        }
    }
    
    public void saveLog(List<LogEntry> log) {
        try (PrintWriter writer = new PrintWriter(new FileWriter(logFile))) {
            writer.println("# Raft Log for Node: " + nodeId);
            writer.println("# Generated at: " + LocalDateTime.now().format(formatter));
            writer.println("# Format: INDEX,TERM,COMMAND");
            writer.println("");
            
            for (LogEntry entry : log) {
                writer.printf("%d,%d,%s%n", 
                    entry.getIndex(), entry.getTerm(), entry.getCommand());
            }
        } catch (IOException e) {
            System.err.println("Failed to save log: " + e.getMessage());
        }
    }
    
    public List<LogEntry> loadLog() {
        if (!logFile.exists()) {
            List<LogEntry> defaultLog = new ArrayList<>();
            defaultLog.add(new LogEntry(0, "INIT", 0));
            return defaultLog;
        }
        
        try (BufferedReader reader = new BufferedReader(new FileReader(logFile))) {
            List<LogEntry> log = new ArrayList<>();
            String line;
            
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (line.startsWith("#") || line.isEmpty()) {
                    continue;
                }
                
                String[] parts = line.split(",", 3);
                if (parts.length == 3) {
                    int index = Integer.parseInt(parts[0]);
                    int term = Integer.parseInt(parts[1]);
                    String command = parts[2];
                    log.add(new LogEntry(term, command, index));
                }
            }
            
            if (log.isEmpty()) {
                log.add(new LogEntry(0, "INIT", 0));
            }
            
            return log;
        } catch (Exception e) {
            System.err.println("Failed to load log: " + e.getMessage());
            List<LogEntry> defaultLog = new ArrayList<>();
            defaultLog.add(new LogEntry(0, "INIT", 0));
            return defaultLog;
        }
    }
    
    public void cleanup() {
        if (stateFile.exists()) {
            stateFile.delete();
        }
        if (logFile.exists()) {
            logFile.delete();
        }
    }
    
    public static class StateData {
        private final int currentTerm;
        private final String votedFor;
        
        public StateData(int currentTerm, String votedFor) {
            this.currentTerm = currentTerm;
            this.votedFor = votedFor;
        }
        
        public int getCurrentTerm() {
            return currentTerm;
        }
        
        public String getVotedFor() {
            return votedFor;
        }
    }
}