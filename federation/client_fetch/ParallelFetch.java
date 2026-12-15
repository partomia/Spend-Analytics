import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

/**
 * N parallel connections: bench_fetch_1m split into N disjoint slices (mod(txn_id, N) = i), one connection and one
 * query per slice, all started together. Not a single-query result.
 *
 * java -cp TrinoJDBC42.jar:. ParallelFetch <N> <runs> "<extra URL properties>"
 * Reads TRINO_HOST, TRINO_PORT, TRINO_USER, TRINO_PASSWORD from the environment (never printed).
 * One JSON line per run: wall time until the last slice finishes, start/end epoch ms (for the coordinator CPU
 * samples), per-slice rows / seconds / checksum, total rows and checksum, client CPU.
 */
public class ParallelFetch {
    public static void main(String[] a) throws Exception {
        final int n = Integer.parseInt(a[0]);
        int runs = Integer.parseInt(a[1]);
        String extra = a.length > 2 && !a[2].equals("-") ? a[2] : "";
        final String url = "jdbc:trino://" + System.getenv("TRINO_HOST") + ":" + System.getenv().getOrDefault("TRINO_PORT", "443")
                + ";AuthenticationType=LDAP Authentication;Catalog=iceberg;Schema=rsingh_spend_anl_fed" + (extra.isEmpty() ? "" : ";" + extra);
        final Properties p = new Properties();
        p.setProperty("UID", System.getenv("TRINO_USER"));
        p.setProperty("PWD", System.getenv("TRINO_PASSWORD"));
        Class.forName("com.simba.trino.jdbc42.Driver");
        com.sun.management.OperatingSystemMXBean os =
                (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        int ncpu = Runtime.getRuntime().availableProcessors();
        for (int run = 1; run <= runs; run++) {
            final String tag = "cfbp_" + n + "_" + run + "_" + System.currentTimeMillis();
            final CountDownLatch ready = new CountDownLatch(n);
            final CountDownLatch go = new CountDownLatch(1);
            final long[] rows = new long[n];
            final double[] secs = new double[n];
            final BigDecimal[] sums = new BigDecimal[n];
            final AtomicReference<Throwable> err = new AtomicReference<>();
            List<Thread> ts = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                final int slice = i;
                Thread t = new Thread(() -> {
                    try (Connection c = DriverManager.getConnection(url, p); Statement s = c.createStatement()) {
                        ready.countDown();
                        go.await();                       // connections open first; the slices start together
                        long t0 = System.nanoTime();
                        long r = 0;
                        BigDecimal sum = BigDecimal.ZERO;
                        try (ResultSet rs = s.executeQuery("SELECT * FROM iceberg.rsingh_spend_anl_fed.bench_fetch_1m WHERE mod(txn_id, "
                                + n + ") = " + slice + " /* " + tag + "_s" + slice + " */")) {
                            while (rs.next()) {
                                r++;
                                BigDecimal v = rs.getBigDecimal(9);
                                if (v != null) {
                                    sum = sum.add(v);
                                }
                            }
                        }
                        rows[slice] = r;
                        sums[slice] = sum;
                        secs[slice] = (System.nanoTime() - t0) / 1e9;
                    } catch (Throwable e) {
                        err.compareAndSet(null, e);
                        ready.countDown();
                    }
                });
                t.start();
                ts.add(t);
            }
            ready.await();
            long cpu0 = os.getProcessCpuTime();
            long w0 = System.nanoTime();
            long e0 = System.currentTimeMillis();
            go.countDown();
            for (Thread t : ts) {
                t.join();
            }
            double wall = (System.nanoTime() - w0) / 1e9;
            long e1 = System.currentTimeMillis();
            double cpu = (os.getProcessCpuTime() - cpu0) / 1e9;
            if (err.get() != null) {
                System.out.println("{\"n\": " + n + ", \"run\": " + run + ", \"error\": \"" + err.get().toString().replace("\"", "'") + "\"}");
                continue;
            }
            long total = 0;
            BigDecimal sum = BigDecimal.ZERO;
            StringBuilder sl = new StringBuilder();
            for (int i = 0; i < n; i++) {
                total += rows[i];
                sum = sum.add(sums[i]);
                sl.append(i == 0 ? "" : ", ").append("{\"slice\": ").append(i).append(", \"rows\": ").append(rows[i])
                        .append(", \"s\": ").append(secs[i]).append("}");
            }
            System.out.println("{\"n\": " + n + ", \"run\": " + run + ", \"tag\": \"" + tag + "\", \"wall_s\": " + wall
                    + ", \"start_epoch_ms\": " + e0 + ", \"end_epoch_ms\": " + e1 + ", \"rows\": " + total
                    + ", \"checksum\": \"" + sum.toPlainString() + "\", \"slices\": [" + sl + "]"
                    + ", \"client_cpu_s\": " + cpu + ", \"client_cpu_pct_of_one_core\": " + Math.round(1000.0 * cpu / wall) / 10.0
                    + ", \"client_cpu_pct_of_host\": " + Math.round(1000.0 * cpu / wall / ncpu) / 10.0 + ", \"client_vcpu\": " + ncpu + "}");
        }
    }
}
