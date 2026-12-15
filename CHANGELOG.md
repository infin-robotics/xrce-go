# Changelog

## 0.1.0 (2026-12-15)


### Features

* add an example decoding packed WRITE_DATA samples ([12eaaf2](https://github.com/infin-robotics/xrce-go/commit/12eaaf25b8662a46775c84164559125282cf0127))
* decode all WRITE_DATA formats with a caller-supplied Sizer ([33b9fda](https://github.com/infin-robotics/xrce-go/commit/33b9fdaa5c5a7dc70024a43786f6279a30ba6c11))
* decode binary entity representations and their QoS for all entity kinds ([425ba3e](https://github.com/infin-robotics/xrce-go/commit/425ba3e4572d1741eb8e97348c280e0918c4d137))
* decode CREATE_CLIENT properties and require driver consent to admit them ([0fd9d3d](https://github.com/infin-robotics/xrce-go/commit/0fd9d3d1c339d53b8da03b0c67422756df3c7f4e))
* decode standard DDS-XRCE 1.0 binary entity forms on request ([2ef181a](https://github.com/infin-robotics/xrce-go/commit/2ef181a304ffd602e7750e4a7875a4e60d2f85e2))
* encode agent discovery INFO with UDPv4 and UDPv6 locators ([6c06baa](https://github.com/infin-robotics/xrce-go/commit/6c06baa2a7ba4699a8ca0948cdbf2ce0360d8945))
* expose the sans-I/O XRCE agent at the module root with reliable streams and operation replies ([cea8e58](https://github.com/infin-robotics/xrce-go/commit/cea8e58da6b9f47bca45e5e8c4e72c463a9a56bb))
* expose xrcelite writer snapshots and non-blocking diagnostics ([5d561ed](https://github.com/infin-robotics/xrce-go/commit/5d561ed05a8b03b734c69e18c1b3e12ebd504758))
* handle XRCE session setup, discovery and time sync without I/O ([c558d11](https://github.com/infin-robotics/xrce-go/commit/c558d11789c79bff1528126f925d3765f86cc0ce))
* observe protocol decisions in Batch.Event and expose Session.WindowFull ([c33e058](https://github.com/infin-robotics/xrce-go/commit/c33e0584e3a838a8730612e70a3aa667acc4d654))
* report successful WRITE_DATA status from Complete; add Session.Release ([1bfad44](https://github.com/infin-robotics/xrce-go/commit/1bfad44f0a84a87122f5303a4d749f1f3f7b3fa4))
* **xrcelite:** answer unicast and opt-in multicast agent discovery with reachable locators ([ac40dc5](https://github.com/infin-robotics/xrce-go/commit/ac40dc58be229a92543e8d8a01082a6cda23da88))
* **xrcelite:** drain queued samples with NextBatch and iterate over samples or batches ([57ebff8](https://github.com/infin-robotics/xrce-go/commit/57ebff82e8339592092a9a89ae73c1b660fbab8e))
* **xrcelite:** receive raw samples from a single XRCE client over UDP ([785fbb8](https://github.com/infin-robotics/xrce-go/commit/785fbb8ae4941c04b36b910630fcab2e921a248e))


### Bug Fixes

* **xrcelite:** explicitly refuse unsupported client properties ([5914b72](https://github.com/infin-robotics/xrce-go/commit/5914b727c38d47018ab3b229cd5d0be71210b124))
* **xrcelite:** queue only reliable replies that need to wait for an acknowledgement ([d72cc46](https://github.com/infin-robotics/xrce-go/commit/d72cc46ee7fa4b53ad0cff11302945907e5f6877))
* **xrcelite:** validate entity replacements and match decoded values on reuse ([a6a0432](https://github.com/infin-robotics/xrce-go/commit/a6a043217c0819ef3f1fd4f84437d1c8c281b453))
