# Contributing to dci_manager

This repository is published as part of DCI2.0 / DHRC. We welcome bug reports, feature requests, documentation improvements, and contributions through pull requests.

Unless explicitly stated otherwise, contributions are submitted under the terms of this repository's [LICENSE](./LICENSE).

Additional copyright notices for contributions are generally recorded in the [NOTICE](./NOTICE) file. Existing copyright and other attribution notices that must be retained under applicable licenses must be preserved.

If you have questions, design requests, or ideas, use GitHub [Discussions](https://github.com/openkasugai/dci_manager/discussions).

## Reporting bugs, requesting features, and improving documentation

Use GitHub [Issues](https://github.com/openkasugai/dci_manager/issues). Apply labels only if you have permission to do so.

### Bug reports

- The corresponding label is `bug`.
- Include the following information at the top of the issue:
  - Environment
  - DCI2.0 / DHRC version
  - Description of the problem
  - Reproduction steps

### Feature requests

- The corresponding label is `enhancement`.
- Include the following information at the top of the issue:
  - Functional specifications
  - References to related discussions or documents

### Documentation improvements

- The corresponding label is `documentation`.
- Include the following information at the top of the issue:
  - Overview
  - Target document and proposed change

However, pull requests for minor documentation fixes, such as correcting typos or broken links, may be submitted without creating an issue. This exception applies only to fixes that do not affect specifications or behavior.

## Security vulnerabilities

Do not report security vulnerabilities in public issues, discussions, or pull requests.
Use GitHub [Private vulnerability reporting](https://github.com/openkasugai/dci_manager/security/advisories) to report security vulnerabilities.

## Sensitive information

Do not include secrets, credentials, real environment IP addresses, customer information, unpublished configuration details, private keys, tokens, or unsanitized logs in issues, discussions, pull requests, commits, examples, screenshots, or logs. When sharing logs, remove or mask secrets, credentials, real environment IP addresses, customer information, hostnames, tokens, and other sensitive information.

## Pull Requests

Before implementing new features or making substantial design changes, please discuss your proposal in GitHub Issues or Discussions.

As a general rule, each pull request should focus on a single purpose. Submit unrelated changes in separate pull requests.

- First, fork this repository and create a topic branch from the `main` branch of your fork.
  - Topic branches can have any branch name.
- After making your changes, open a pull request against the `main` branch of this public repository.
- You must agree to the [DCO](https://developercertificate.org/) to contribute to this repository.
  - Add the following signature to every commit message to indicate that you agree with the DCO.
    - `Signed-off-by: Random J Developer <random@example.com>`
    - In the sign-off, use a name by which you can be consistently identified (such as your real name, handle, or other identity) and an email address associated with your GitHub account, including a GitHub-provided `noreply` email address.
    - Disclosure of your real name is not required. Impersonation or the use of a name intended to mislead others about your identity is not permitted.
    - `git commit -s` can add the signature.
- Associate a pull request with the corresponding issue.
  - If there is no corresponding issue, create a new one before creating a pull request. This also applies if you have discussed the proposal in Discussions.
  - However, the minor documentation fixes described above do not require creating or linking an issue.
- In the pull request, describe the changes and their rationale, along with the validation performed (including the steps taken) and its results. If any necessary validation could not be performed, describe what was not validated and why.

Pull requests must be reviewed and approved by maintainers before merging. Where required checks are configured, they must pass.

## Use of Generative AI

The use of generative AI tools is permitted, subject to the following requirements:

- Contributors must review, understand, and validate all AI-generated content before submission and take responsibility for their contributions.
- Contributors must review the terms of use of AI tools and ensure compliance with applicable copyright, licensing, and intellectual property requirements.
- Material use of generative AI must be disclosed in the pull request or through an Assisted-by: commit trailer. Minor assistance, such as routine code completion or proofreading, does not require disclosure. When in doubt, disclosure is recommended.
- AI tools must not be treated as copyright holders or DCO signatories. Human contributors are responsible for certifying the DCO and providing their own sign-offs.
- Sensitive information must not be provided to AI tools that are not authorized to handle such information.
- All contributions remain subject to the project's existing contribution requirements, regardless of whether AI tools are used.

Maintainers may reject contributions that do not comply with this policy.

## Becoming a maintainer

Contributors who make sustained and valuable contributions to the project may be invited to join the maintainers and help maintain and manage the project, following consultation with the existing maintainers.

## Release Cycle

This repository does not follow a fixed release cycle. Updates are made as needed, based on bug fixes, documentation updates, maintenance needs, and changes in DCI2.0 / DHRC development.

Release tags may be created when maintainers determine that a public release point is necessary.
