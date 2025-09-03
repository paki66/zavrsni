package hr.unipu.fipu;

import java.io.Serializable;
import java.util.List;

public abstract class RaftMessage implements Serializable {
    private static final long serialVersionUID = 1L;
    
    protected final int term;
    protected final String candidateId;
    
    public RaftMessage(int term, String candidateId) {
        this.term = term;
        this.candidateId = candidateId;
    }
    
    public int getTerm() {
        return term;
    }
    
    public String getCandidateId() {
        return candidateId;
    }
    
    public static class RequestVote extends RaftMessage {
        private final int lastLogIndex;
        private final int lastLogTerm;
        
        public RequestVote(int term, String candidateId, int lastLogIndex, int lastLogTerm) {
            super(term, candidateId);
            this.lastLogIndex = lastLogIndex;
            this.lastLogTerm = lastLogTerm;
        }
        
        public int getLastLogIndex() {
            return lastLogIndex;
        }
        
        public int getLastLogTerm() {
            return lastLogTerm;
        }
    }
    
    public static class RequestVoteResponse extends RaftMessage {
        private final boolean voteGranted;
        
        public RequestVoteResponse(int term, String candidateId, boolean voteGranted) {
            super(term, candidateId);
            this.voteGranted = voteGranted;
        }
        
        public boolean isVoteGranted() {
            return voteGranted;
        }
    }
    
    public static class AppendEntries extends RaftMessage {
        private final int prevLogIndex;
        private final int prevLogTerm;
        private final List<LogEntry> entries;
        private final int leaderCommit;
        
        public AppendEntries(int term, String leaderId, int prevLogIndex, int prevLogTerm, 
                           List<LogEntry> entries, int leaderCommit) {
            super(term, leaderId);
            this.prevLogIndex = prevLogIndex;
            this.prevLogTerm = prevLogTerm;
            this.entries = entries;
            this.leaderCommit = leaderCommit;
        }
        
        public int getPrevLogIndex() {
            return prevLogIndex;
        }
        
        public int getPrevLogTerm() {
            return prevLogTerm;
        }
        
        public List<LogEntry> getEntries() {
            return entries;
        }
        
        public int getLeaderCommit() {
            return leaderCommit;
        }
        
        public boolean isHeartbeat() {
            return entries == null || entries.isEmpty();
        }
    }
    
    public static class AppendEntriesResponse extends RaftMessage {
        private final boolean success;
        private final int matchIndex;
        
        public AppendEntriesResponse(int term, String followerId, boolean success, int matchIndex) {
            super(term, followerId);
            this.success = success;
            this.matchIndex = matchIndex;
        }
        
        public boolean isSuccess() {
            return success;
        }
        
        public int getMatchIndex() {
            return matchIndex;
        }
    }
}