package hr.unipu.fipu;

import java.io.Serializable;

public class LogEntry implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private final int term;
    private final String command;
    private final int index;
    
    public LogEntry(int term, String command, int index) {
        this.term = term;
        this.command = command;
        this.index = index;
    }
    
    public int getTerm() {
        return term;
    }
    
    public String getCommand() {
        return command;
    }
    
    public int getIndex() {
        return index;
    }
    
    @Override
    public String toString() {
        return String.format("LogEntry{term=%d, command='%s', index=%d}", term, command, index);
    }
}