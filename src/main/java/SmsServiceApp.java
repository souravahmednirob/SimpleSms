import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import com.google.common.util.concurrent.RateLimiter;

class ServiceConfig {
    int service_id;
    String service_name;
    int max_tps;
    int max_worker_threads;
    boolean status;
    int priority;
    Timestamp updatedAt;

    public ServiceConfig(int service_id, String service_name, int max_tps, int max_worker_threads, boolean status, int priority, Timestamp updatedAt) {
        this.service_id = service_id;
        this.service_name = service_name;
        this.max_tps = max_tps;
        this.max_worker_threads = max_worker_threads;
        this.status = status;
        this.priority = priority;
        this.updatedAt = updatedAt;
    }
}

class MsisdnData {
    int id;
    String msisdn;
    String messageText;
    String status;
    Timestamp sendTime;
    String serviceType;
    int retryCount;

    public MsisdnData(int id, String msisdn, String messageText, String status, Timestamp sendTime, String serviceType, int retryCount) {
        this.id = id;
        this.msisdn = msisdn;
        this.messageText = messageText;
        this.status = status;
        this.sendTime = sendTime;
        this.serviceType = serviceType;
        this.retryCount = retryCount;
    }
}

class DatabaseManager {
    private static DatabaseManager instance;
    private final String dbUrl = "jdbc:mysql://localhost:3306/sms_service_db";
    private final String dbUsername = "root";
    private final String dbPassword = "admin";

    static class UpdateEntry {
        int id;
        String status;
        int retryCount;

        public UpdateEntry(int id, String status, int retryCount) {
            this.id = id;
            this.status = status;
            this.retryCount = retryCount;
        }
    }

    private final List<UpdateEntry> batchUpdates = Collections.synchronizedList(new ArrayList<>());
    private final int BATCH_SIZE = 1000;

    private DatabaseManager() {
        try {
            Class.forName("com.mysql.cj.jdbc.Driver");
        } catch (Exception e) {
            System.err.println("JDBC driver load failed: " + e.getMessage());
        }
    }

    public static synchronized DatabaseManager getInstance() {
        if (instance == null) instance = new DatabaseManager();
        return instance;
    }

    public List<ServiceConfig> getAllServiceConfigs() {
        List<ServiceConfig> configs = new ArrayList<>();
        String query = "SELECT * FROM service_config WHERE status = true ORDER BY priority ASC";
        try (Connection conn = DriverManager.getConnection(dbUrl, dbUsername, dbPassword);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(query)) {
            while (rs.next()) {
                configs.add(new ServiceConfig(
                        rs.getInt("service_id"),
                        rs.getString("service_name"),
                        rs.getInt("max_tps"),
                        rs.getInt("max_worker_threads"),
                        rs.getBoolean("status"),
                        rs.getInt("priority"),
                        rs.getTimestamp("updated_at")
                ));
            }
        } catch (SQLException e) {
            System.err.println("Error getAllServiceConfigs: " + e.getMessage());
        }
        return configs;
    }

    public List<MsisdnData> getPendingMessagesForService(String serviceType, int batchSize) {
        List<MsisdnData> messages = new ArrayList<>();
        String query = "SELECT * FROM msisdn_data WHERE status = 'PENDING' AND service_type = ? LIMIT ?";
        try (Connection conn = DriverManager.getConnection(dbUrl, dbUsername, dbPassword);
             PreparedStatement pstmt = conn.prepareStatement(query)) {
            pstmt.setString(1, serviceType);
            pstmt.setInt(2, batchSize);
            try (ResultSet rs = pstmt.executeQuery()) {
                while (rs.next()) {
                    messages.add(new MsisdnData(
                            rs.getInt("id"),
                            rs.getString("msisdn"),
                            rs.getString("message_text"),
                            rs.getString("status"),
                            rs.getTimestamp("send_time"),
                            rs.getString("service_type"),
                            rs.getInt("retry_count")
                    ));
                }
            }
        } catch (SQLException e) {
            System.err.println("Error getPendingMessagesForService: " + e.getMessage());
        }
        return messages;
    }

    public void updateMessageStatus(int id, String newStatus, int retryCount) {
        synchronized (batchUpdates) {
            batchUpdates.add(new UpdateEntry(id, newStatus, retryCount));
            if (batchUpdates.size() >= BATCH_SIZE) {
                flushBatch();
            }
        }
    }

    public void flushBatch() {
        if (batchUpdates.isEmpty()) return;

        final List<UpdateEntry> toFlush;
        synchronized (batchUpdates) {
            toFlush = new ArrayList<>(batchUpdates);
            batchUpdates.clear();
        }

        final String query = "UPDATE msisdn_data SET status = ?, retry_count = ? WHERE id = ?";

        try (Connection conn = DriverManager.getConnection(dbUrl, dbUsername, dbPassword);
             PreparedStatement pstmt = conn.prepareStatement(query)) {

            toFlush.forEach(entry -> {
                try {
                    pstmt.setString(1, entry.status);
                    pstmt.setInt(2, entry.retryCount);
                    pstmt.setInt(3, entry.id);
                    pstmt.addBatch();
                } catch (SQLException ex) {
                    System.err.println("Error adding to batch: " + ex.getMessage());
                }
            });

            int[] results = pstmt.executeBatch();
            System.out.println("Batch update successful: " + results.length + " rows affected.");

        } catch (SQLException e) {
            System.err.println("Error in flushBatch: " + e.getMessage());
        }
    }

    public void insertDummyData() {
        try (Connection conn = DriverManager.getConnection(dbUrl, dbUsername, dbPassword)) {
            conn.setAutoCommit(false);
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DELETE FROM msisdn_data");
                stmt.execute("DELETE FROM service_table_mapping");
                stmt.execute("DELETE FROM table_config");
                stmt.execute("DELETE FROM service_config");
            }
            String insertService = "INSERT INTO service_config (service_id, service_name, max_tps, max_worker_threads, status, priority, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)";
            try (PreparedStatement ps = conn.prepareStatement(insertService)) {
                ps.setInt(1, 1);
                ps.setString(2, "SMS Service");
                ps.setInt(3, 40);
                ps.setInt(4, 20);
                ps.setBoolean(5, true);
                ps.setInt(6, 1);
                ps.setTimestamp(7, new Timestamp(System.currentTimeMillis()));
                ps.addBatch();
                ps.setInt(1, 2);
                ps.setString(2, "OTP Verification");
                ps.setInt(3, 40);
                ps.setInt(4, 15);
                ps.setBoolean(5, true);
                ps.setInt(6, 2);
                ps.setTimestamp(7, new Timestamp(System.currentTimeMillis()));
                ps.addBatch();
                ps.setInt(1, 3);
                ps.setString(2, "Balance Check");
                ps.setInt(3, 20);
                ps.setInt(4, 5);
                ps.setBoolean(5, true);
                ps.setInt(6, 3);
                ps.setTimestamp(7, new Timestamp(System.currentTimeMillis()));
                ps.addBatch();
                ps.executeBatch();
            }
            String insertTable = "INSERT INTO table_config (table_id, table_name, db_url, db_username, db_password, description) VALUES (?, ?, ?, ?, ?, ?)";
            try (PreparedStatement ps = conn.prepareStatement(insertTable)) {
                ps.setInt(1, 1);
                ps.setString(2, "msisdn_data");
                ps.setString(3, dbUrl);
                ps.setString(4, dbUsername);
                ps.setString(5, dbPassword);
                ps.setString(6, "MSISDN data table");
                ps.addBatch();
                ps.setInt(1, 2);
                ps.setString(2, "user_base");
                ps.setString(3, dbUrl);
                ps.setString(4, dbUsername);
                ps.setString(5, dbPassword);
                ps.setString(6, "User base table with passwords");
                ps.addBatch();
                ps.setInt(1, 3);
                ps.setString(2, "billing_data");
                ps.setString(3, dbUrl);
                ps.setString(4, dbUsername);
                ps.setString(5, dbPassword);
                ps.setString(6, "Billing related table");
                ps.addBatch();
                ps.executeBatch();
            }
            String insertMapping = "INSERT INTO service_table_mapping (mapping_id, service_id, table_id, is_primary) VALUES (?, ?, ?, ?)";
            try (PreparedStatement ps = conn.prepareStatement(insertMapping)) {
                ps.setInt(1, 1); ps.setInt(2, 1); ps.setInt(3, 1); ps.setBoolean(4, true); ps.addBatch();
                ps.setInt(1, 2); ps.setInt(2, 1); ps.setInt(3, 2); ps.setBoolean(4, false); ps.addBatch();
                ps.setInt(1, 3); ps.setInt(2, 2); ps.setInt(3, 1); ps.setBoolean(4, true); ps.addBatch();
                ps.setInt(1, 4); ps.setInt(2, 3); ps.setInt(3, 3); ps.setBoolean(4, true); ps.addBatch();
                ps.executeBatch();
            }
            String insertMsisdn = "INSERT INTO msisdn_data (id, msisdn, message_text, status, send_time, service_type, retry_count) VALUES (?, ?, ?, ?, ?, ?, ?)";
            try (PreparedStatement ps = conn.prepareStatement(insertMsisdn)) {
                final int TOTAL = 100000;
                IntStream.rangeClosed(1, TOTAL).parallel().forEach(i -> {
                    try {
                        synchronized (ps) {
                            ps.setInt(1, i);
                            ps.setString(2, "88017" + String.format("%08d", i));
                            ps.setString(3, "Dummy message " + i);
                            ps.setString(4, "PENDING");
                            ps.setTimestamp(5, new Timestamp(System.currentTimeMillis()));
                            String serviceType = (i % 3 == 0) ? "SMS" : ((i % 3 == 1) ? "OTP" : "Balance");
                            ps.setString(6, serviceType);
                            ps.setInt(7, i % 3);
                            ps.addBatch();
                            if (i % 1000 == 0) {
                                ps.executeBatch();
                            }
                        }
                    } catch (SQLException e) {
                        System.err.println("Error in parallel insert: " + e.getMessage());
                    }
                });
                ps.executeBatch();
            }
            conn.commit();
            System.out.println("Dummy data inserted successfully.");
        } catch (SQLException e) {
            System.err.println("insertDummyData error: " + e.getMessage());
        }
    }
}

class ServiceTask implements Callable<String> {
    private final int serviceId;
    private final String serviceType;
    private final MsisdnData msg;
    private final DatabaseManager dbManager;
    private final RateLimiter globalBucket;
    private final RateLimiter serviceBucket;
    private final AtomicInteger tpsCounter;

    public ServiceTask(int serviceId, String serviceType, MsisdnData msg, DatabaseManager dbManager, RateLimiter globalBucket, RateLimiter serviceBucket, AtomicInteger tpsCounter) {
        this.serviceId = serviceId;
        this.serviceType = serviceType;
        this.msg = msg;
        this.dbManager = dbManager;
        this.globalBucket = globalBucket;
        this.serviceBucket = serviceBucket;
        this.tpsCounter = tpsCounter;
    }

    @Override
    public String call() {
        try {
            System.out.println("Sending " + serviceType + " to " + msg.msisdn + ": " + msg.messageText);
            dbManager.updateMessageStatus(msg.id, "SENT", msg.retryCount);
            tpsCounter.incrementAndGet();
            return "OK serviceId=" + serviceId + " msgId=" + msg.id;
        } catch (Exception e) {
            int newRetry = msg.retryCount + 1;
            if (newRetry > 3) {
                dbManager.updateMessageStatus(msg.id, "FAILED", newRetry);
            } else {
                dbManager.updateMessageStatus(msg.id, "PENDING", newRetry);
            }
            return "ERROR serviceId=" + serviceId + " msg=" + e.getMessage();
        }
    }
}

public class SmsServiceApp {
    public static void main(String[] args) throws InterruptedException {
        DatabaseManager dbManager = DatabaseManager.getInstance();
        dbManager.insertDummyData();

        List<ServiceConfig> services = dbManager.getAllServiceConfigs();
        if (services.isEmpty()) {
            System.out.println("No services found. Exiting.");
            return;
        }
        Map<Integer, ServiceConfig> serviceMap = new HashMap<>();

        services.parallelStream().forEach(sc -> serviceMap.put(sc.service_id, sc));

        RateLimiter globalBucket = RateLimiter.create(100.0);

        Map<Integer, RateLimiter> serviceBuckets = new HashMap<>();
        Map<Integer, ThreadPoolExecutor> poolMap = new HashMap<>();

        services.parallelStream().forEach(sc -> {
            serviceBuckets.put(sc.service_id, RateLimiter.create(sc.max_tps));
            int threads = Math.max(1, sc.max_worker_threads);
            BlockingQueue<Runnable> q = new ArrayBlockingQueue<>(1000);
            ThreadPoolExecutor exec = new ThreadPoolExecutor(threads, threads, 60L, TimeUnit.SECONDS, q, new ThreadPoolExecutor.CallerRunsPolicy());
            poolMap.put(sc.service_id, exec);
            System.out.println("Created pool for service " + sc.service_id + " with threads=" + threads + " TPS=" + sc.max_tps);
        });

        AtomicInteger tpsCounter = new AtomicInteger(0);
        ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor();
        monitor.scheduleAtFixedRate(() -> {
            int tps = tpsCounter.getAndSet(0);
            System.out.println("[MONITOR] TPS=" + tps);
            poolMap.forEach((sid, p) -> System.out.println("pool[" + sid + "] active=" + p.getActiveCount() + " queue=" + p.getQueue().size()));
        }, 1, 1, TimeUnit.SECONDS);

        ScheduledExecutorService batchFlusher = Executors.newSingleThreadScheduledExecutor();
        batchFlusher.scheduleAtFixedRate(dbManager::flushBatch, 10, 10, TimeUnit.SECONDS);

        ScheduledExecutorService mainScheduler = Executors.newSingleThreadScheduledExecutor();

        mainScheduler.scheduleAtFixedRate(() -> {
            services.parallelStream().forEach(sc -> {
                ThreadPoolExecutor pool = poolMap.get(sc.service_id);
                RateLimiter serviceBucket = serviceBuckets.get(sc.service_id);
                String serviceType = sc.service_name.toUpperCase().replace(" SERVICE", "").replace(" VERIFICATION", "").replace(" CHECK", "");
                List<MsisdnData> pending = dbManager.getPendingMessagesForService(serviceType, 1000);
                pending.parallelStream().forEach(msg -> {
                    if (serviceBucket.tryAcquire() && globalBucket.tryAcquire()) {
                        ServiceTask t = new ServiceTask(sc.service_id, serviceType, msg, dbManager, globalBucket, serviceBucket, tpsCounter);
                        pool.submit(t);
                    }
                });
            });
        }, 0, 500, TimeUnit.MILLISECONDS);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            poolMap.forEach((sid, p) -> p.shutdown());
            monitor.shutdownNow();
            mainScheduler.shutdownNow();
            batchFlusher.shutdownNow();
            dbManager.flushBatch();
        }));

        Thread.currentThread().join();
    }
}