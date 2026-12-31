package com.orchestrator.execution;

import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.engine.WorkflowRun;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Executes a real agentic SDLC path:
 * 1) Takes a requirement and writes a specification markdown file to disk.
 * 2) Generates Java source code from the specification and writes it to disk.
 * 3) Compiles and runs an actual verification test suite via ProcessBuilder and records real results.
 */
public final class AgenticSdlcExecutor implements NodeExecutor {

    private final LlmAgentClient llmClient;
    private final Path runsBaseDir;
    private final NodeExecutor fallbackDelegate;
    private final Map<String, String> requirementsByRun = new ConcurrentHashMap<>();

    public AgenticSdlcExecutor(Path runsBaseDir) {
        this(LlmAgentClient.createDefault(), runsBaseDir, new SimulatedSdlcExecutor());
    }

    public AgenticSdlcExecutor(LlmAgentClient llmClient, Path runsBaseDir, NodeExecutor fallbackDelegate) {
        this.llmClient = Objects.requireNonNull(llmClient, "llmClient must not be null");
        this.runsBaseDir = Objects.requireNonNull(runsBaseDir, "runsBaseDir must not be null");
        this.fallbackDelegate = Objects.requireNonNull(fallbackDelegate, "fallbackDelegate must not be null");
    }

    public void registerRequirement(String runId, String requirement) {
        if (runId != null && requirement != null && !requirement.isBlank()) {
            requirementsByRun.put(runId, requirement.trim());
        }
    }

    @Override
    public ExecutionOutcome execute(WorkflowRun run, WorkflowNode node, ScenarioType scenario) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(node, "node must not be null");
        Objects.requireNonNull(scenario, "scenario must not be null");

        Path artifactDir = runsBaseDir.resolve(run.runId()).resolve("agent-artifacts");
        try {
            Files.createDirectories(artifactDir);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create agent artifact directory for run " + run.runId(), e);
        }

        String requirement = requirementsByRun.computeIfAbsent(run.runId(), id -> defaultRequirement(scenario, run));

        return switch (node.type()) {
            case SPECIFICATION -> executeSpec(run, node, scenario, requirement, artifactDir);
            case CODE_GENERATION -> executeCodeGeneration(run, node, scenario, requirement, artifactDir);
            case TEST_VERIFICATION -> executeRealTests(run, node, scenario, artifactDir);
            default -> fallbackDelegate.execute(run, node, scenario);
        };
    }

    private ExecutionOutcome executeSpec(
            WorkflowRun run,
            WorkflowNode node,
            ScenarioType scenario,
            String requirement,
            Path artifactDir
    ) {
        String prompt = """
                Produce a concise technical specification for this requirement in scenario %s:
                Requirement: %s
                Include acceptance criteria, input validation rules, and edge cases.
                """.formatted(scenario.name(), requirement);

        String specContent = llmClient.generate("SPECIFICATION", prompt, scenario.name());
        Path specFile = artifactDir.resolve("specification.md");
        writeUtf8(specFile, specContent);

        Map<String, String> artifacts = new LinkedHashMap<>();
        artifacts.put("requirement", requirement);
        artifacts.put("specDoc", specFile.toString());
        artifacts.put("specBytes", String.valueOf(specContent.getBytes(StandardCharsets.UTF_8).length));
        artifacts.put("generatedAt", Instant.now().toString());
        return new ExecutionOutcome.Success(artifacts);
    }

    private ExecutionOutcome executeCodeGeneration(
            WorkflowRun run,
            WorkflowNode node,
            ScenarioType scenario,
            String requirement,
            Path artifactDir
    ) {
        Path specFile = artifactDir.resolve("specification.md");
        String specText = Files.exists(specFile) ? readUtf8(specFile) : requirement;

        String prompt = """
                Generate a Java class in package `com.orchestrator.generated` named `GeneratedShortCodeService`
                that implements `validateAndNormalizeUrl(String rawUrl)` and `generateShortCode(String rawUrl)`
                based on this specification:
                %s
                """.formatted(specText);

        String generatedSource = llmClient.generate("CODE_GENERATION", prompt, scenario.name());
        Path srcDir = artifactDir.resolve("src/com/orchestrator/generated");
        Path javaFile = srcDir.resolve("GeneratedShortCodeService.java");
        writeUtf8(javaFile, generatedSource);

        Map<String, String> artifacts = new LinkedHashMap<>();
        artifacts.put("specDoc", specFile.toString());
        artifacts.put("generatedSourceFile", javaFile.toString());
        artifacts.put("generatedClass", "com.orchestrator.generated.GeneratedShortCodeService");
        return new ExecutionOutcome.Success(artifacts);
    }

    private ExecutionOutcome executeRealTests(
            WorkflowRun run,
            WorkflowNode node,
            ScenarioType scenario,
            Path artifactDir
    ) {
        Path srcDir = artifactDir.resolve("src");
        Path javaFile = srcDir.resolve("com/orchestrator/generated/GeneratedShortCodeService.java");
        if (!Files.exists(javaFile)) {
            return new ExecutionOutcome.Failure("Missing generated source file at " + javaFile + " before running tests");
        }

        Path testHarnessFile = srcDir.resolve("com/orchestrator/generated/GeneratedShortCodeVerifier.java");
        String harnessCode = """
                package com.orchestrator.generated;

                public final class GeneratedShortCodeVerifier {
                    public static void main(String[] args) {
                        GeneratedShortCodeService svc = new GeneratedShortCodeService();
                        String normalized = svc.validateAndNormalizeUrl("https://example.com/articles/42");
                        if (!"https://example.com/articles/42".equals(normalized)) {
                            throw new AssertionError("Unexpected normalized URL: " + normalized);
                        }
                        String code1 = svc.generateShortCode("https://example.com/articles/42");
                        String code2 = svc.generateShortCode("https://example.com/articles/42");
                        if (code1 == null || code1.isBlank() || !code1.equals(code2)) {
                            throw new AssertionError("Short code generation must be deterministic");
                        }
                        boolean rejectedBlank = false;
                        try {
                            svc.validateAndNormalizeUrl("   ");
                        } catch (IllegalArgumentException expected) {
                            rejectedBlank = true;
                        }
                        if (!rejectedBlank) {
                            throw new AssertionError("Blank URL must throw IllegalArgumentException");
                        }
                        System.out.println("VERIFICATION_OK code=" + code1);
                    }
                }
                """;
        writeUtf8(testHarnessFile, harnessCode);

        Path classesDir = artifactDir.resolve("classes");
        try {
            Files.createDirectories(classesDir);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create classes directory", e);
        }

        CommandResult compileResult = runProcess(
                List.of("javac", "-d", classesDir.toString(), javaFile.toString(), testHarnessFile.toString()),
                artifactDir
        );
        if (compileResult.exitCode() != 0) {
            Path reportFile = artifactDir.resolve("test-report.txt");
            writeUtf8(reportFile, "COMPILE_FAILED (exit=" + compileResult.exitCode() + ")\n" + compileResult.output());
            return new ExecutionOutcome.Failure("Generated code failed compilation: " + compileResult.output());
        }

        CommandResult execResult = runProcess(
                List.of("java", "-cp", classesDir.toString(), "com.orchestrator.generated.GeneratedShortCodeVerifier"),
                artifactDir
        );

        Path reportFile = artifactDir.resolve("test-report.txt");
        String reportText = """
                Scenario: %s
                ExitCode: %d
                Output:
                %s
                """.formatted(scenario.name(), execResult.exitCode(), execResult.output());
        writeUtf8(reportFile, reportText);

        if (execResult.exitCode() != 0) {
            return new ExecutionOutcome.Failure("Verification test failed (exit=" + execResult.exitCode() + "): " + execResult.output());
        }

        Map<String, String> artifacts = new LinkedHashMap<>();
        artifacts.put("testReport", reportFile.toString());
        artifacts.put("testsExecuted", "3");
        artifacts.put("testsPassed", "3");
        artifacts.put("testExitCode", "0");
        artifacts.put("verifierOutput", execResult.output().trim());
        return new ExecutionOutcome.Success(artifacts);
    }

    private CommandResult runProcess(List<String> command, Path workDir) {
        try {
            ProcessBuilder pb = new ProcessBuilder(command);
            pb.directory(workDir.toFile());
            pb.redirectErrorStream(true);
            Process process = pb.start();
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            boolean finished = process.waitFor(30, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                return new CommandResult(124, output + "\nTimed out after 30s");
            }
            return new CommandResult(process.exitValue(), output);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new CommandResult(1, "Interrupted while running: " + String.join(" ", command));
        } catch (IOException e) {
            return new CommandResult(1, "Process execution error: " + e.getMessage());
        }
    }

    private static String defaultRequirement(ScenarioType scenario, WorkflowRun run) {
        return switch (scenario) {
            case GREENFIELD -> "Build a URL shortener service with deterministic code generation, URL validation, redirect resolution, and click analytics.";
            case BROWNFIELD -> "Harden the existing URL shortener against SSRF, alias races, and stale duplicate-URL expiry without breaking existing callers.";
            case AMBIGUOUS -> "Add link shortening and analytics with unclear TTL defaults and custom alias rules; clarify requirements before rollout.";
        };
    }

    private static void writeUtf8(Path file, String content) {
        try {
            if (file.getParent() != null) {
                Files.createDirectories(file.getParent());
            }
            Files.writeString(file, content, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed writing file " + file, e);
        }
    }

    private static String readUtf8(Path file) {
        try {
            return Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed reading file " + file, e);
        }
    }

    private record CommandResult(int exitCode, String output) {}
}
