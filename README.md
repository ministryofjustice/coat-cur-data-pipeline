[![MOJ Repository Compliance Badge](https://github-community.service.justice.gov.uk/repository-standards/api/coat-cur-data-pipeline/badge)](https://github-community.service.justice.gov.uk/repository-standards/technical-standard/repositories/coat-cur-data-pipeline)

Cloud Optimisation and Accoutability Team CUR Data Pipeline
This repository maintains the Cloud Optimisation and Accountability Team's Cost and Usage Report)Data Pipeline.

The pipeline is comprised of a Python job than runs as a container on AP's [Airflow infrastructure](https://github.com/ministryofjustice/analytical-platform-airflow).

The pipeline's purpose is to create an Athena table from a S3 bucket in APDP, so that the data can be ingested by [CaDeT](https://github.com/moj-analytical-services/create-a-derived-table).

# Releasing a new version

If the pipeline code is updated, you will need to make a new container release. To release a new container, we use GitHub's native [repository release system](https://docs.github.com/en/repositories/releasing-projects-on-github/managing-releases-in-a-repository).

Creating a new release will automatically run the [container release workflow](.github/workflows/release-container.yml), which will publish a new container version to ECR. The [validate released image workflow](.github/workflows/validate-released-image.yml) then runs the same ECR checks that Analytical Platform Airflow performs before you open a PR there.

A [weekly scheduled ECR Grype scan](.github/workflows/scheduled-ecr-grype.yml) also runs against the latest release tag, so newly disclosed fixable high/critical CVEs are caught between releases.

You will then need to update the container version in [AP's Airflow configuration](https://github.com/ministryofjustice/analytical-platform-airflow), to run the new container in Airflow.