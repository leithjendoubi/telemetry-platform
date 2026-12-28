package com.telemetry.alerting;

import static com.tngtech.archunit.core.domain.properties.HasName.Predicates.nameMatching;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/**
 * Hexagonal architecture of spec 7.4 (13.5: ArchUnit, zero violations): the domain knows nothing but Java; the
 * application knows the domain and its own ports (plus Spring's transaction annotation); adapters depend inward,
 * never on each other; only the config package wires them.
 */
@AnalyzeClasses(packages = "com.telemetry.alerting", importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {

    @ArchTest
    static final ArchRule DOMAIN_IS_FRAMEWORK_FREE = classes()
            .that()
            .resideInAPackage("..alerting.domain..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage("..alerting.domain..", "java..")
            .because("spec 7.4: the domain layer has no framework dependency");

    @ArchTest
    static final ArchRule APPLICATION_DEPENDS_ON_DOMAIN_ONLY = classes()
            .that()
            .resideInAPackage("..alerting.application..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage(
                    "..alerting.application..", "..alerting.domain..", "java..", "org.springframework.transaction..")
            .because("use cases talk to the outside only through their ports");

    @ArchTest
    static final ArchRule ADAPTERS_DO_NOT_KNOW_EACH_OTHER = slices().matching(
                    "com.telemetry.alerting.adapters.(*).(*)..")
            .should()
            .notDependOnEachOther();

    @ArchTest
    static final ArchRule ONLY_CONFIG_KNOWS_THE_ADAPTERS = noClasses()
            .that()
            .resideInAnyPackage("..alerting.domain..", "..alerting.application..")
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("..alerting.adapters..", "..alerting.config..");

    @ArchTest
    static final ArchRule NO_PACKAGE_CYCLES =
            slices().matching("com.telemetry.alerting.(**)").should().beFreeOfCycles();

    /**
     * Keeps the exception in .trivyignore.yaml true: CVE-2026-47884, -47890 and -47892 of Spring Framework 6.2
     * (fixed only in 7.x) need XSLT views, view fragments or WebFlux functional endpoints. Same rule in the other
     * Java services. See docs/adr/0006-accepted-spring-6-cves.md before changing it.
     */
    @ArchTest
    static final ArchRule NO_SPRING_FEATURES_OF_ACCEPTED_CVES = noClasses()
            .should()
            .dependOnClassesThat(nameMatching("org\\.springframework\\.web\\.reactive\\.function\\.server\\..*"
                    + "|org\\.springframework\\.web\\.servlet\\.view\\.xslt\\..*"
                    + "|org\\.springframework\\.web\\.servlet\\.function\\..*"
                    + "|org\\.springframework\\.web\\.reactive\\.socket\\..*"
                    + "|org\\.springframework\\.web\\.bind\\.(annotation\\.(ModelAttribute|InitBinder)|WebDataBinder)"
                    + "|org\\.eclipse\\.jetty\\..*"
                    + "|org\\.springframework\\.web\\..*\\.Fragment(sRendering)?(\\$.*)?"))
            .because("the CVEs accepted in .trivyignore.yaml are only harmless while these features are unused");
}
