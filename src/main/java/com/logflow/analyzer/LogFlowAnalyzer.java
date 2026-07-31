package com.logflow.analyzer;

import java.io.IOException;
import java.util.Scanner;

public class LogFlowAnalyzer {
    public static void main(String[] args) throws Exception {
        String logDir = null;
        String hostLogDir = null;
        String idConfigPath = null;
        boolean forceReindex = false;

        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--reindex")) {
                forceReindex = true;
            } else if (args[i].equals("--host-path") && i + 1 < args.length) {
                hostLogDir = args[++i];
            } else if (args[i].equals("--id-config") && i + 1 < args.length) {
                idConfigPath = args[++i];
            } else {
                logDir = args[i];
            }
        }

        if (logDir == null) {
            System.out.println("Usage: java -jar app.jar <log_directory> [--reindex] [--host-path <host_path>] [--id-config <path>]");
            System.exit(1);
        }

        if (hostLogDir == null) hostLogDir = logDir;

        String dbPath = "/db";

        // Loaded once and shared by both the indexer (write path) and the
        // reconstructor (related-ID expansion path) so both always agree on
        // exactly the same named ID types. Load order: --id-config -> <dbPath>/
        // id-patterns.json (lets a user override patterns without rebuilding the
        // image) -> bundled classpath default. ID typing is an enhancement, not
        // a hard requirement, so a load failure degrades to "no named types"
        // rather than aborting the whole run.
        IdExtractor idExtractor;
        try {
            idExtractor = new IdExtractor(IdPatternConfig.load(idConfigPath, dbPath));
        } catch (IOException e) {
            System.err.println("  [Warn] Failed to load id-patterns.json (" + e.getMessage()
                + ") - typed ID extraction disabled for this run.");
            idExtractor = new IdExtractor(IdPatternConfig.empty());
        }

        LogIndexer indexer = new LogIndexer(dbPath, idExtractor);

        LogIndexer.SchemaCheckResult schemaResult = indexer.ensureSchemaCompatible();
        switch (schemaResult) {
            case REBUILT_INCOMPATIBLE -> {
                System.out.println("=================================================");
                System.out.println("  Existing index used an older format.");
                System.out.println("  Performing a one-time full reindex to upgrade...");
                System.out.println("=================================================");
            }
            case FRESH -> System.out.println("No index found. Starting initial indexing...");
            case COMPATIBLE -> {
                if (forceReindex) System.out.println("--reindex: rebuilding from scratch...");
            }
        }

        boolean needsFullRebuild = forceReindex
            || schemaResult == LogIndexer.SchemaCheckResult.REBUILT_INCOMPATIBLE
            || schemaResult == LogIndexer.SchemaCheckResult.FRESH;

        if (needsFullRebuild) {
            indexer.indexDirectory(logDir);
            indexer.writeSchemaVersion();
        } else {
            System.out.println("=================================================");
            System.out.println("  Existing index found — checking for new/changed files...");
            System.out.println("=================================================");
            indexer.indexDirectoryIncremental(logDir);
        }

        TraceReconstructor reconstructor = new TraceReconstructor(indexer, logDir, hostLogDir, idExtractor);
        Scanner scanner = new Scanner(System.in);

        System.out.println("\n================================================");
        System.out.println("  LogFlow Analyzer ready.");
        System.out.println("  Enter a Case ID, UUID, keyword, or username.");
        System.out.println("  Add \"--from <datetime> --until <datetime>\" to narrow by time,");
        System.out.println("  e.g. 0056363 --from 2026-05-13 09:00 --until 2026-05-13 11:00");
        System.out.println("  Type 'exit' to quit.");
        System.out.println("================================================");

        while (true) {
            System.out.print("\n> ");
            System.out.flush();
            if (!scanner.hasNextLine()) break;
            String input = scanner.nextLine();
            if (input == null || input.isBlank()) continue;
            if ("exit".equalsIgnoreCase(input.trim())) break;
            try {
                reconstructor.searchAndPrint(input.trim());
            } catch (Exception e) {
                System.err.println("Search error: " + e.getMessage());
                e.printStackTrace();
            }
        }

        indexer.close();
        System.out.println("Goodbye!");
    }
}
