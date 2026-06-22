package com.simplekafka.broker;

/**
 * Holds information about a broker in the Build Your Own Kafka cluster
 */
public class BrokerInfo {
    private final int id;
    private final String host;
    private final int port;
    
    public BrokerInfo(int id, String host, int port) {
        this.id = id;
        this.host = host;
        this.port = port;
    }
    
    public int getId() {
        return id;
    }
    
    public String getHost() {
        return host;
    }
    
    public int getPort() {
        return port;
    }
    
    @Override
    public String toString() {
        return "BrokerInfo{id=" + id + ", host='" + host + "', port=" + port + "}";
    }
    
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        
        BrokerInfo other = (BrokerInfo) obj;
        return id == other.id;
    }
    
    @Override
    public int hashCode() {
        return Integer.hashCode(id);
    }
}

//id — a unique number for each broker (Broker 1, Broker 2, Broker 3). ZooKeeper uses this to tell brokers apart
//host — the machine address (e.g. localhost or an IP)
//port — which port this broker listens on (9091, 9092, 9093)
//equals() — two brokers are the same if they have the same id. Used when the Controller checks "is this broker already registered?"
//hashCode() — needed whenever you put BrokerInfo objects into a HashSet or HashMap