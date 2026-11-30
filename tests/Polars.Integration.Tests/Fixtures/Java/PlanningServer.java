package org.apache.iceberg.rest;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Scan;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;

/**
 * Iceberg's REST test server (RESTCatalogServer of the apache/iceberg-rest-fixture image: its catalog, adapter and
 * servlet) with the planning its tests set (Polars.NET's integration tests compile this against the image's jar):
 * <ul>
 *   <li>PLANNING_ASYNC=true: plans asynchronously (submitted, then fetched by plan id);</li>
 *   <li>PLAN_TASK_SIZE=n: n file scan tasks per plan task (the image's default is 100);</li>
 *   <li>SCAN_PLANNING_MODE=server: the tables' config asks clients to plan on the server (the image never says so);</li>
 *   <li>STRIP_LOAD_CREDENTIALS=true: loaded tables come without credentials (vended with the plans only).</li>
 * </ul>
 */
public class PlanningServer {
  public static void main(String[] args) throws Exception {
    Map<String, String> config = Maps.newHashMap(RCKUtils.environmentCatalogConfig());
    config.putIfAbsent("catalog-impl", JdbcCatalog.class.getName());
    config.putIfAbsent("uri", "jdbc:sqlite::memory:");
    config.putIfAbsent("jdbc.schema-version", "V1");
    Catalog catalog = CatalogUtil.buildIcebergCatalog("rest_backend", config, new Configuration());
    Map<String, String> env = System.getenv();
    boolean async = Boolean.parseBoolean(env.getOrDefault("PLANNING_ASYNC", "false"));
    int size = Integer.parseInt(env.getOrDefault("PLAN_TASK_SIZE", "100"));
    String mode = env.get("SCAN_PLANNING_MODE");
    boolean strip = Boolean.parseBoolean(env.getOrDefault("STRIP_LOAD_CREDENTIALS", "false"));

    RESTServerCatalogAdapter adapter = new RESTServerCatalogAdapter(new RESTCatalogServer.CatalogContext(catalog, config)) {
      @Override
      public <T extends RESTResponse> T handleRequest(Route route, Map<String, String> vars, HTTPRequest request, Class<T> responseType,
          Consumer<Map<String, String>> headers) {
        T response = super.handleRequest(route, vars, request, responseType, headers);
        if (response instanceof LoadTableResponse loaded && (mode != null || strip)) {
          Map<String, String> tableConfig = new HashMap<>(loaded.config());
          if (strip) tableConfig.keySet().removeIf(k -> k.startsWith("s3.access-key-id") || k.startsWith("s3.secret-access-key") || k.startsWith("s3.session-token"));
          if (mode != null) tableConfig.put("scan-planning-mode", mode);
          LoadTableResponse.Builder builder = LoadTableResponse.builder().withTableMetadata(loaded.tableMetadata()).addAllConfig(tableConfig);
          if (!strip) builder.addAllCredentials(loaded.credentials());
          @SuppressWarnings("unchecked")
          T changed = (T) builder.build();
          return changed;
        }
        return response;
      }
    };
    adapter.setPlanningBehavior(new RESTCatalogAdapter.PlanningBehavior() {
      @Override public int numberFileScanTasksPerPlanTask() { return size; }
      @Override public boolean shouldPlanTableScanAsync(Scan<?, FileScanTask, ?> scan) { return async; }
    });
    ServletContextHandler context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
    context.addServlet(new ServletHolder(new RESTCatalogServlet(adapter)), "/*");
    Server server = new Server(Integer.parseInt(config.getOrDefault("rest.port", "8181")));
    server.setHandler(context);
    server.start();
    server.join();
  }
}
