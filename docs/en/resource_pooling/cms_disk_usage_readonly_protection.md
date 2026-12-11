---
description: This document describes CMS Disk Threshold Management and Detection in openGauss, covering topics such as Availability, Feature Overview, Benefits, Description, Enhancements, Constraints, and Dependencies.
keywords: [openGauss, CMS Disk Threshold Management and Detection, features, Availability, Feature Overview]
---

# CMS Disk Threshold Management and Detection

## Availability<a name="section3480125215575"></a>

This feature has been available since the oGRAC version.

## Feature Overview<a name="section5814521587"></a>

CMS disk threshold management and detection periodically collects capacity information of the database local data directory and the DSS shared storage VG and determines the disk usage risk based on a unified threshold.

## Benefits<a name="section148987345811"></a>

When the disk usage reaches the threshold, this feature automatically switches the database to read-only mode, preventing instance exceptions, log write failures, or service data risks caused by a continuously full disk.

## Description<a name="section117041846581"></a>

oGRAC adds the CM disk threshold management capability, which supports periodic capacity collection of the database local data directory and the DSS shared storage VG by CMS and determines the disk usage risk based on a unified threshold. When the usage of the local disk or DSS VG reaches the configured threshold, CMS can automatically switch the database to read-only mode. After the disk usage falls below the threshold, CMS can automatically restore the database to the read/write state under the control of the cooling time. This feature provides a unified `cms diskreadonly` management command, which supports querying the current disk usage, threshold configuration, and automatic read-only protection status, as well as online adjustment of the threshold, collection interval, cooling time, and automatic protection switch. The configuration items take effect persistently after being written to `cms.ini`, and the CMS background task continuously collects information and executes the protection logic at the configured interval.

## Enhancements<a name="section21149265913"></a>

None.

## Constraints<a name="section51513617597"></a>

This feature applies only to scenarios where CMS is deployed and can properly collect local file system and DSS information.

## Dependencies<a name="section20491151513592"></a>

This feature depends on the CMS management component and the normal reachability of the database local storage and DSS shared storage.
