package com.telemetry.baseline;

import static com.tngtech.archunit.core.domain.properties.HasName.Predicates.nameMatching;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/** Architecture rules of baseline B0 (spec 13.5: ArchUnit, zero violations). */
@AnalyzeClasses(packages = "com.telemetry.baseline", importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {

    @ArchTest
    static final ArchRule NO_PACKAGE_CYCLES =
            slices().matching("com.telemetry.baseline.(*)..").should().beFreeOfCycles();

    @ArchTest
    static final ArchRule ADAPTERS_DO_NOT_KNOW_HTTP = noClasses()
            .that()
            .resideInAnyPackage("..baseline.auth..", "..baseline.store..")
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("..baseline.api..", "org.springframework.web..", "org.springframework.http..");

    /** Same rule as the platform services: keeps the exception of ADR-0006 true (.trivyignore.yaml). */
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
