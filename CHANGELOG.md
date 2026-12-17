# Changelog

## [2.11.1](https://github.com/equinor/fmu-sumo-uploader/compare/2.11.0...v2.11.1) (2026-12-17)


### Bug Fixes

* deprecation warning for sumo config path ([#317](https://github.com/equinor/fmu-sumo-uploader/issues/317)) ([3b1d4ef](https://github.com/equinor/fmu-sumo-uploader/commit/3b1d4efe6a8240c382c50e706b1312378059096f))

## [2.11.0](https://github.com/equinor/fmu-sumo-uploader/compare/2.10.0...2.11.0) (2026-11-16)


### Features

* Include response body in upload HTTP errors ([#314](https://github.com/equinor/fmu-sumo-uploader/issues/314)) ([d7a91bb](https://github.com/equinor/fmu-sumo-uploader/commit/d7a91bbcc6d42a12561323f737be1893b9f1b2c5))

## [2.10.0](https://github.com/equinor/fmu-sumo-uploader/compare/2.9.0...2.10.0) (2026-11-13)


### Features

* support base64 MD5 checksums in file metadata ([#310](https://github.com/equinor/fmu-sumo-uploader/issues/310)) ([cbb4cee](https://github.com/equinor/fmu-sumo-uploader/commit/cbb4cee497304604d749a553b3f2e76f51e25284))
* verify metadata checksum matches blob checksum ([#305](https://github.com/equinor/fmu-sumo-uploader/issues/305)) ([11037c6](https://github.com/equinor/fmu-sumo-uploader/commit/11037c68d736f5ea9e2e128b632f6d07e177ed35))


### Bug Fixes

* do not copy file.checksum_md5 from _sumo.blob_md5 ([f636754](https://github.com/equinor/fmu-sumo-uploader/commit/f636754aeecfe92c74b90e1aafbf0c47520ba847))
* do not try to verify size and checksum for parameters. ([d3c73df](https://github.com/equinor/fmu-sumo-uploader/commit/d3c73df5ab82685fff2bbc1e4b30479db4e15d12))
* restore parameter merge functionality. ([45d7c30](https://github.com/equinor/fmu-sumo-uploader/commit/45d7c30c0169b666dddcdb68136bff8e488e6aa2))
* stricter check for decoding of encoded checksum. ([0e1dd15](https://github.com/equinor/fmu-sumo-uploader/commit/0e1dd15110ad9d0bde322104f55902f398533c40))

## [2.9.0](https://github.com/equinor/fmu-sumo-uploader/compare/2.8.0...2.9.0) (2026-10-15)


### Features

* verify if it's ensemble level through metadata ([#304](https://github.com/equinor/fmu-sumo-uploader/issues/304)) ([9a4ce1a](https://github.com/equinor/fmu-sumo-uploader/commit/9a4ce1a936434866b96688e5d1242f17a6508b6b))


### Bug Fixes

* calculate upload rate per object ([#296](https://github.com/equinor/fmu-sumo-uploader/issues/296)) ([3e5e45e](https://github.com/equinor/fmu-sumo-uploader/commit/3e5e45e53b3d839ebf17394edee432ae67d18685))
* revert to allow python 3.11 ([#299](https://github.com/equinor/fmu-sumo-uploader/issues/299)) ([6817877](https://github.com/equinor/fmu-sumo-uploader/commit/6817877fc11645fbe4d03ac57afe4820af236e3b))
