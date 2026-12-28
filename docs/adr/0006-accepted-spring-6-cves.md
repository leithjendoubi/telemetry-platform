# ADR-0006: Image-scan findings: patch what can be patched, guard what cannot

- Status: accepted
- Date: 2026-11-05
- Context: the first CI run failed stage 4 (Trivy, HIGH/CRITICAL with a fix available) on all three images.
  Spec 6.5 fixes Spring Boot 3; spec 14.4 asks for an image scan in CI.

## Findings and decisions

1. **Outdated Spring Boot patch level (the cause of most findings).** Spring Boot 3.5.7 -> **3.5.16**, the newest 3.5.x.
   This alone fixed Spring Framework, spring-kafka, kafka-clients, Micrometer and most Tomcat/Netty/Jackson findings.
   Still within spec 6.5.
2. **Libraries still behind after 3.5.16.** Raised to the smallest fixing patch version in the parent POM
   (Jackson 2.21.7, Netty 4.1.137.Final, Tomcat 10.1.59, PostgreSQL driver 42.7.12, and kafka-clients' codecs lz4-java
   1.11.4, snappy-java 1.1.10.9). Same minor lines; `mvn verify` green (all integration tests). Each line is removed
   once Boot manages that version or newer.
3. **Base images.** Python `3.12.15-slim-trixie` -> `3.12.16-slim-trixie` (contains the fixed `apt`). The newest
   `eclipse-temurin:21.0.12.1_1-jre` still had `apt` CVE-2026-109518 (HIGH, fixed by Ubuntu): both Java Dockerfiles
   upgrade only `apt` and `libapt-pkg7.0` in the runtime stage, until a newer Temurin tag contains the fix.
4. **Three CRITICAL Spring Framework 6.2 CVEs fixed only in Spring Framework 7 (= Spring Boot 4):**
   CVE-2026-47884 (XsltView RCE), CVE-2026-47890 (SSE with view fragments), CVE-2026-47892 (WebFlux functional
   endpoint header predicates). Our code uses none of these features (only annotated `@RestController`s).
   Moving to Spring Boot 4 would change the spec 6.5 stack and is a migration of several days.
   **Decision: accept them for now, guarded and time-boxed.**
   - `.trivyignore.yaml` lists exactly these 3 ids, each limited to the exact package version (`@6.2.19`), with a
     reason and `expired_at: 2026-12-31`. A version change or the date makes Trivy report them again (CI red).
   - ArchUnit rule `NO_SPRING_FEATURES_OF_ACCEPTED_CVES` in both Java services fails the build if code starts using
     `web.reactive.function.server`, `web.servlet.view.xslt` or view `Fragment`/`FragmentsRendering`. Checked: planted
     uses of RouterFunction, FragmentsRendering and XsltView make it fail; RestController, WebClient and plain SSE
     are not affected.
   - Without the ignore file, the scan shows only these 3 CVEs (checked 2026-11-05), so nothing else is hidden.

## Consequences

- CI stage 4 can be green while Spring Framework 6.2 contains known CRITICAL bugs in unused features. README's
  "Honest status" says so.
- **Renewed on 2026-12-28 until 2027-03-31, with six more CVEs.** The fixes for the Spring 6.2 line
  (6.2.20) exist only for customers with commercial support; the free fix is Spring Framework 7.0.9, that
  is Spring Boot 4. The scan of that day also reported a Tomcat CVE, patched with 10.1.62, and six CVEs that none of our
  code can trigger:

  | CVE | Needs | Why not here |
  |-----|-------|--------------|
  | CVE-2026-59313 (spring-webmvc) | SSE through the functional web framework | the alert stream is an annotated controller with JSON events |
  | CVE-2026-59282 (spring-beans) | user-supplied property paths bound to an object with lists | controllers take simple parameters and JSON bodies only |
  | CVE-2026-47889 (spring-web) | WebFlux on Jetty 12 Core | Netty and Tomcat, and no cookies |
  | CVE-2026-47893 (spring-webflux) | a WebSocket endpoint | none |
  | CVE-2026-111108, CVE-2026-111115 (kafka-clients) | a Kafka broker that parses requests | the services are clients |

  `NO_SPRING_FEATURES_OF_ACCEPTED_CVES` now also forbids those Spring features and Jetty. The two Kafka CVEs do affect the
  broker container of the compose stack (`apache/kafka:3.8.1`): it is for local use and must not be exposed.
- **To do before 2027-03-31:** move to Spring Boot 4. Spring Boot 3.5 gets no more free security fixes, so renewing
  again is not a good answer.
