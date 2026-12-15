import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Properties;

/**
 * Client fetch benchmark: SELECT * of a fixed 1,000,000-row table over JDBC, no per-row work beyond counting
 * the rows and summing one numeric column (the checksum).
 *
 * java -cp TrinoJDBC42.jar:. FetchBench <label> <runs> <fetchSize|0> "<extra URL properties or ->"
 * Reads TRINO_HOST, TRINO_PORT, TRINO_USER, TRINO_PASSWORD from the environment (never printed).
 * One JSON line per run on stdout: label, run, tag (in the SQL, to find the query on the server), connect_s,
 * first_row_s (open connection to first row), execute_to_last_row_s, rows, checksum, client CPU.
 */
public class FetchBench {
    public static void main(String[] a) throws Exception {
        String label = a[0];
        int runs = Integer.parseInt(a[1]);
        int fetchSize = Integer.parseInt(a[2]);
        String extra = a.length > 3 && !a[3].equals("-") ? a[3] : "";
        String url = "jdbc:trino://" + System.getenv("TRINO_HOST") + ":" + System.getenv().getOrDefault("TRINO_PORT", "443")
                + ";AuthenticationType=LDAP Authentication;Catalog=iceberg;Schema=rsingh_spend_anl_fed" + (extra.isEmpty() ? "" : ";" + extra);
        Properties p = new Properties();
        p.setProperty("UID", System.getenv("TRINO_USER"));
        p.setProperty("PWD", System.getenv("TRINO_PASSWORD"));
        Class.forName("com.simba.trino.jdbc42.Driver");
        com.sun.management.OperatingSystemMXBean os =
                (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        int ncpu = Runtime.getRuntime().availableProcessors();
        System.out.println("{\"host\": {\"vcpu\": " + ncpu + ", \"ram_gb\": " + Math.round(os.getTotalPhysicalMemorySize() / 1e9 * 10) / 10.0
                + ", \"java\": \"" + System.getProperty("java.version") + "\", \"os\": \"" + System.getProperty("os.name") + " "
                + System.getProperty("os.arch") + "\"}}");
        for (int run = 1; run <= runs; run++) {
            String tag = "cfb_" + label + "_" + run + "_" + System.currentTimeMillis();
            String sql = "SELECT * FROM iceberg.rsingh_spend_anl_fed.bench_fetch_1m /* " + tag + " */";
            long t0 = System.nanoTime();
            long cpu0 = os.getProcessCpuTime();
            Connection c = DriverManager.getConnection(url, p);
            long t1 = System.nanoTime();
            Statement s = c.createStatement();
            if (fetchSize > 0) {
                s.setFetchSize(fetchSize);
            }
            long t2 = System.nanoTime();
            ResultSet rs = s.executeQuery(sql);
            long rows = 0;
            BigDecimal sum = BigDecimal.ZERO;
            long tFirst = 0;
            long cpuFetch0 = os.getProcessCpuTime();
            while (rs.next()) {
                if (rows == 0) {
                    tFirst = System.nanoTime();
                }
                rows++;
                BigDecimal v = rs.getBigDecimal(9);
                if (v != null) {
                    sum = sum.add(v);
                }
            }
            long t3 = System.nanoTime();
            long cpu1 = os.getProcessCpuTime();
            int effFetch = s.getFetchSize();
            rs.close();
            s.close();
            c.close();
            double fetchWall = (t3 - t2) / 1e9;
            double cpuFetch = (cpu1 - cpuFetch0) / 1e9;
            System.out.println("{\"label\": \"" + label + "\", \"run\": " + run + ", \"tag\": \"" + tag + "\", \"fetch_size_set\": " + fetchSize
                    + ", \"fetch_size_reported\": " + effFetch + ", \"connect_s\": " + (t1 - t0) / 1e9
                    + ", \"first_row_s\": " + (tFirst - t0) / 1e9 + ", \"execute_to_last_row_s\": " + fetchWall
                    + ", \"rows\": " + rows + ", \"checksum\": \"" + sum.toPlainString() + "\""
                    + ", \"client_cpu_s_fetch\": " + cpuFetch + ", \"client_cpu_s_total\": " + (cpu1 - cpu0) / 1e9
                    + ", \"client_cpu_pct_of_one_core\": " + Math.round(1000.0 * cpuFetch / fetchWall) / 10.0
                    + ", \"client_cpu_pct_of_host\": " + Math.round(1000.0 * cpuFetch / fetchWall / ncpu) / 10.0 + "}");
        }
    }
}
