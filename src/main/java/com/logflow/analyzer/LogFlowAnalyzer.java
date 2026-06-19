package com.logflow.analyzer;

import java.util.Scanner;

public class LogFlowAnalyzer {
    public static void main(String[] args) throws Exception {
        String logDir = null;
        boolean forceReindex = false;

        for (String arg : args) {
            if (arg.equals("--reindex")) forceReindex = true;
            else logDir = arg;
        }

        if (logDir == null) {
            System.out.println("Usage: java -jar app.jar <log_directory> [--reindex]");
            System.exit(1);
        }

        String dbPath = "/db";
        LogIndexer indexer = new LogIndexer(dbPath);

        if (!forceReindex && indexer.hasExistingIndex()) {
            System.out.println("=================================================");
            System.out.println("  Existing index found — skipping indexing.");
            System.out.println("  To rebuild: restart with --reindex flag.");
            System.out.println("=================================================");
        } else {
            if (forceReindex) System.out.println("--reindex: rebuilding from scratch...");
            else              System.out.println("No index found. Starting initial indexing...");
            indexer.indexDirectory(logDir);
        }

        TraceReconstructor reconstructor = new TraceReconstructor(indexer, logDir);
        Scanner scanner = new Scanner(System.in);

        System.out.println("\n================================================");
        System.out.println("  LogFlow Analyzer ready.");
        System.out.println("  Enter a Case ID, UUID, keyword, or username.");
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