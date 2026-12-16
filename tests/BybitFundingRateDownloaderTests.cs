/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using NUnit.Framework;
using QuantConnect.Securities;

namespace QuantConnect.DataProcessing.Tests
{
    [TestFixture]
    public class BybitFundingRateDownloaderTests
    {
        private static readonly Dictionary<string, string> LeanTickersByMarketTicker =
            BybitFundingRateDownloader.GetLeanTickersByMarketTicker(new[]
            {
                Entry(Market.Bybit, "BONKUSDT", SecurityType.CryptoFuture, "1000BONKUSDT"),
                Entry(Market.Bybit, "BABYDOGEUSDT", SecurityType.CryptoFuture, "1000000BABYDOGEUSDT"),
                Entry(Market.Bybit, "BTCUSDT", SecurityType.CryptoFuture, "BTCUSDT"),
                Entry(Market.Bybit, "PEPEUSDC", SecurityType.CryptoFuture, "1000PEPEPERP"),
                // spot rows and other markets must not be used for perpetual futures
                Entry(Market.Bybit, "SHIBUSDT", SecurityType.Crypto, "1000SHIBUSDT"),
                Entry(Market.Binance, "PEPEUSDT", SecurityType.CryptoFuture, "1000PEPEUSDT"),
            });

        private string _folder;

        [SetUp]
        public void SetUp()
        {
            _folder = Path.Combine(Path.GetTempPath(), $"bybit-funding-{Guid.NewGuid():N}");
            Directory.CreateDirectory(Path.Combine(_folder, "existing"));
            Directory.CreateDirectory(Path.Combine(_folder, "output"));
        }

        [TearDown]
        public void TearDown()
        {
            Directory.Delete(_folder, true);
        }

        [TestCase("1000BONKUSDT", "BONKUSDT")]
        [TestCase("1000000BABYDOGEUSDT", "BABYDOGEUSDT")]
        [TestCase("BTCUSDT", "BTCUSDT")]
        [TestCase("BTCPERP", "BTCUSDC")]
        [TestCase("ETHPERP", "ETHUSDC")]
        [TestCase("1000PEPEPERP", "PEPEUSDC")]
        [TestCase("1000BONKPERP", "1000BONKUSDC")]
        [TestCase("NEWCOINUSDT", "NEWCOINUSDT")]
        [TestCase("1000SHIBUSDT", "1000SHIBUSDT")]
        [TestCase("PERPUSDT", "PERPUSDT")]
        [TestCase("1000PEPEUSDT", "1000PEPEUSDT")]
        public void MapsTheExchangeSymbolToTheLeanTicker(string exchangeSymbol, string expectedLeanTicker)
        {
            Assert.AreEqual(expectedLeanTicker, BybitFundingRateDownloader.GetLeanTicker(exchangeSymbol, LeanTickersByMarketTicker));
        }

        [Test]
        public void KeepsTheBybitNamingWhenThereIsNoSymbolPropertiesDatabase()
        {
            var leanTickersByMarketTicker = BybitFundingRateDownloader.LoadLeanTickersByMarketTicker(
                Path.Combine(_folder, "symbol-properties", "symbol-properties-database.csv"));

            Assert.AreEqual(0, leanTickersByMarketTicker.Count);
            Assert.AreEqual("1000BONKUSDT", BybitFundingRateDownloader.GetLeanTicker("1000BONKUSDT", leanTickersByMarketTicker));
            Assert.AreEqual("BTCUSDC", BybitFundingRateDownloader.GetLeanTicker("BTCPERP", leanTickersByMarketTicker));
        }

        [Test]
        public void LoadsTheBybitCryptoFutureMarketTickersFromTheSymbolPropertiesDatabase()
        {
            var file = WriteSymbolPropertiesDatabase(
                "bybit,BONKUSDT,cryptofuture,BONKUSDT,USDT,1,0.000001,100,1000BONKUSDT,100",
                "bybit,BTCUSDT,cryptofuture,BTCUSDT,USDT,1,0.1,0.001,BTCUSDT,0.001",
                "bybit,SHIBUSDT,crypto,SHIBUSDT,USDT,1,0.000001,1,1000SHIBUSDT,1");

            var leanTickersByMarketTicker = BybitFundingRateDownloader.LoadLeanTickersByMarketTicker(file);

            Assert.AreEqual("BONKUSDT", BybitFundingRateDownloader.GetLeanTicker("1000BONKUSDT", leanTickersByMarketTicker));
            Assert.AreEqual("BTCUSDT", BybitFundingRateDownloader.GetLeanTicker("BTCUSDT", leanTickersByMarketTicker));
            Assert.AreEqual("1000SHIBUSDT", BybitFundingRateDownloader.GetLeanTicker("1000SHIBUSDT", leanTickersByMarketTicker));
        }

        [Test]
        public void AMalformedSymbolPropertiesDatabaseIsNotIgnored()
        {
            // a row cut short, without its contract multiplier, tick and lot size
            var file = WriteSymbolPropertiesDatabase("bybit,BONKUSDT,cryptofuture,BONKUSDT,USDT");

            Assert.Catch(() => BybitFundingRateDownloader.LoadLeanTickersByMarketTicker(file));
        }

        [Test]
        [SetCulture("th-TH")]
        public void APerpUsdtContractNeverImportsTheUsdcUsdtFile()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "usdcusdt.csv"), new[]
            {
                "20231201 00:00:00,0.0001"
            });

            Save("PERPUSDT", new DateTime(2023, 12, 1, 8, 0, 0), 0.0002m);

            CollectionAssert.AreEqual(new[]
            {
                "20231201 08:00:00,0.0002"
            }, File.ReadAllLines(Path.Combine(_folder, "output", "perpusdt.csv")));
        }

        [Test]
        [SetCulture("th-TH")]
        public void SavesUnderTheLeanTickerAndKeepsTheHistoryOfTheExchangeSymbolFile()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "1000bonkusdt.csv"), new[]
            {
                "20231201 00:00:00,0.0001",
                "20231201 08:00:00,0.0002"
            });

            Save("1000BONKUSDT", new DateTime(2023, 12, 1, 16, 0, 0), 0.0003m);

            Assert.IsFalse(File.Exists(Path.Combine(_folder, "output", "1000bonkusdt.csv")));
            CollectionAssert.AreEqual(new[]
            {
                "20231201 00:00:00,0.0001",
                "20231201 08:00:00,0.0002",
                "20231201 16:00:00,0.0003"
            }, File.ReadAllLines(Path.Combine(_folder, "output", "bonkusdt.csv")));
        }

        [Test]
        [SetCulture("th-TH")]
        public void KeepsTheHistoryOfAUsdcPerpetualSavedWithUsdcInsteadOfPerp()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "1000pepeusdc.csv"), new[]
            {
                "20231201 00:00:00,0.0001"
            });

            Save("1000PEPEPERP", new DateTime(2023, 12, 1, 8, 0, 0), 0.0002m);

            CollectionAssert.AreEqual(new[]
            {
                "20231201 00:00:00,0.0001",
                "20231201 08:00:00,0.0002"
            }, File.ReadAllLines(Path.Combine(_folder, "output", "pepeusdc.csv")));
        }

        [Test]
        [SetCulture("th-TH")]
        public void PrefersTheLeanTickerFileOverTheExchangeSymbolFile()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "bonkusdt.csv"), new[]
            {
                "20231201 00:00:00,0.0001",
                "20231201 08:00:00,0.0002"
            });
            File.WriteAllLines(Path.Combine(_folder, "existing", "1000bonkusdt.csv"), new[]
            {
                "20231201 00:00:00,0.0001"
            });

            Save("1000BONKUSDT", new DateTime(2023, 12, 1, 16, 0, 0), 0.0003m);

            CollectionAssert.AreEqual(new[]
            {
                "20231201 00:00:00,0.0001",
                "20231201 08:00:00,0.0002",
                "20231201 16:00:00,0.0003"
            }, File.ReadAllLines(Path.Combine(_folder, "output", "bonkusdt.csv")));
        }

        [Test]
        [SetCulture("th-TH")]
        public void NewRatesReplaceExistingRatesOfTheSameTime()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "btcusdt.csv"), new[]
            {
                "20231201 00:00:00,0.0001",
                "20231201 08:00:00,0.0002"
            });

            Save("BTCUSDT", new DateTime(2023, 12, 1, 8, 0, 0), 0.0005m);

            CollectionAssert.AreEqual(new[]
            {
                "20231201 00:00:00,0.0001",
                "20231201 08:00:00,0.0005"
            }, File.ReadAllLines(Path.Combine(_folder, "output", "btcusdt.csv")));
        }

        [Test]
        [SetCulture("th-TH")]
        public void SaveWithoutMergingDropsForeignRowsAndReplacesWrongValues()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "usdcusdt.csv"), new[]
            {
                "20230906 16:00:00,0.00005039",
                "20250115 12:00:00,0.00005"
            });

            BybitFundingRateDownloader.SaveContentToFile(
                Path.Combine(_folder, "output"),
                Path.Combine(_folder, "existing"),
                "USDCUSDT",
                "USDCUSDT",
                new Dictionary<DateTime, decimal>
                {
                    [new DateTime(2022, 6, 28, 16, 0, 0)] = 0.0001m,
                    [new DateTime(2023, 9, 6, 16, 0, 0)] = 0.00013624m
                },
                mergeExisting: false);

            CollectionAssert.AreEqual(new[]
            {
                "20220628 16:00:00,0.0001",
                "20230906 16:00:00,0.00013624"
            }, File.ReadAllLines(Path.Combine(_folder, "output", "usdcusdt.csv")));
        }

        [Test]
        public void RepairPlanTriggersBothForMixedExistingUsdcUsdtAndMissingPerpUsdt()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "usdcusdt.csv"), new[]
            {
                "20230906 00:00:00,0.0001",
                "20230906 16:00:00,0.00005039",
                "20261215 16:00:00,-0.00011238"
            });

            var plan = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(
                Path.Combine(_folder, "existing"), new DateTime(2026, 12, 16));

            Assert.IsTrue(plan.ReconstructUsdcUsdt);
            Assert.IsTrue(plan.ReconstructPerpUsdt);
            Assert.AreEqual(new DateTime(2026, 12, 17, 0, 0, 0), plan.EndTime);
        }

        [Test]
        public void RepairPlanDoesNothingOnceBothFilesAreClean()
        {
            // Includes legitimate March 2023 hourly USDCUSDT rows before PERPUSDT existed
            File.WriteAllLines(Path.Combine(_folder, "existing", "usdcusdt.csv"), new[]
            {
                "20220628 16:00:00,0.0001",
                "20230311 17:00:00,-0.0012",
                "20230906 16:00:00,0.00013624",
                "20251126 08:00:00,0.0001",
                "20261216 00:00:00,0.0001"
            });
            File.WriteAllLines(Path.Combine(_folder, "existing", "perpusdt.csv"), new[]
            {
                "20230906 00:00:00,0.0001",
                "20250115 12:00:00,0.00005",
                "20251126 08:00:00,-0.0002"
            });

            var plan = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(
                Path.Combine(_folder, "existing"), new DateTime(2026, 12, 16));

            Assert.IsFalse(plan.ReconstructUsdcUsdt);
            Assert.IsFalse(plan.ReconstructPerpUsdt);
        }

        [Test]
        public void RepairPlanDetectsCopiedCombinedFileInPerpUsdt()
        {
            var combined = new[]
            {
                "20220628 16:00:00,0.0001",
                "20230906 16:00:00,0.00005039",
                "20261216 00:00:00,0.0001"
            };
            File.WriteAllLines(Path.Combine(_folder, "existing", "usdcusdt.csv"), combined);
            File.WriteAllLines(Path.Combine(_folder, "existing", "perpusdt.csv"), combined);

            var plan = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(
                Path.Combine(_folder, "existing"), new DateTime(2026, 12, 16));

            Assert.IsTrue(plan.ReconstructUsdcUsdt);
            Assert.IsTrue(plan.ReconstructPerpUsdt);
        }

        [Test]
        public void RepairPlanDetectsForeignNon8HourTimestampInUsdcUsdtEvenWhenPerpUsdtExists()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "usdcusdt.csv"), new[]
            {
                "20220628 16:00:00,0.0001",
                "20250115 12:00:00,0.00005",
                "20261216 00:00:00,0.0001"
            });
            File.WriteAllLines(Path.Combine(_folder, "existing", "perpusdt.csv"), new[]
            {
                "20230906 00:00:00,0.0001",
                "20251126 08:00:00,-0.0002"
            });

            var plan = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(
                Path.Combine(_folder, "existing"), new DateTime(2026, 12, 16));

            Assert.IsTrue(plan.ReconstructUsdcUsdt);
            Assert.IsFalse(plan.ReconstructPerpUsdt);
        }

        [Test]
        public void RepairPlanSkipsCleanStartAndNonOverlappingWindows()
        {
            var existing = Path.Combine(_folder, "existing");

            var cleanStart = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(existing, new DateTime(2019, 11, 1));
            Assert.IsFalse(cleanStart.ReconstructUsdcUsdt);
            Assert.IsFalse(cleanStart.ReconstructPerpUsdt);

            // Post-delisting single-day history does not overlap PERPUSDT
            File.WriteAllLines(Path.Combine(existing, "usdcusdt.csv"), new[]
            {
                "20261215 00:00:00,0.0001"
            });
            var postDelisting = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(existing, new DateTime(2026, 12, 16));
            Assert.IsFalse(postDelisting.ReconstructUsdcUsdt);
            Assert.IsFalse(postDelisting.ReconstructPerpUsdt);

            // Pre-launch history does not overlap PERPUSDT
            File.WriteAllLines(Path.Combine(existing, "usdcusdt.csv"), new[]
            {
                "20220628 16:00:00,0.0001",
                "20230831 16:00:00,0.0001"
            });
            var preLaunch = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(existing, new DateTime(2023, 9, 1));
            Assert.IsFalse(preLaunch.ReconstructUsdcUsdt);
            Assert.IsFalse(preLaunch.ReconstructPerpUsdt);
        }

        [Test]
        public void RepairPlanPreservesExistingTailOnHistoricalReplay()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "usdcusdt.csv"), new[]
            {
                "20230906 00:00:00,0.0001",
                "20261216 16:00:00,0.0001"
            });

            var plan = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(
                Path.Combine(_folder, "existing"), new DateTime(2024, 6, 1));

            Assert.IsTrue(plan.ReconstructUsdcUsdt);
            Assert.IsTrue(plan.ReconstructPerpUsdt);
            Assert.AreEqual(new DateTime(2026, 12, 16, 16, 0, 0), plan.EndTime);
        }

        [Test]
        public void RepairPlanDefersPerpReconstructionWhenEffectiveEndPrecedesPerpDelisting()
        {
            File.WriteAllLines(Path.Combine(_folder, "existing", "usdcusdt.csv"), new[]
            {
                "20230906 00:00:00,0.0001",
                "20240101 16:00:00,0.0001"
            });

            var plan = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(
                Path.Combine(_folder, "existing"), new DateTime(2024, 1, 2));

            Assert.IsTrue(plan.ReconstructUsdcUsdt);
            Assert.IsFalse(plan.ReconstructPerpUsdt);
            Assert.AreEqual(new DateTime(2024, 1, 3, 0, 0, 0), plan.EndTime);
        }

        [Test]
        public void RepairPlanTriggersBothOnFullRebuild()
        {
            var plan = BybitFundingRateDownloader.GetMixedHistoryRepairPlan(Path.Combine(_folder, "existing"), null);

            Assert.IsTrue(plan.ReconstructUsdcUsdt);
            Assert.IsTrue(plan.ReconstructPerpUsdt);
            Assert.GreaterOrEqual(plan.EndTime, DateTime.UtcNow.Date);
        }

        [TestCase(400, 3)]
        [TestCase(450, 3)]
        [TestCase(15, 1)]
        public void DownloadFundingHistoryPagesBackwardWithoutGapsOrDuplicates(int totalRows, int expectedRequests)
        {
            var startTime = new DateTime(2023, 9, 6, 0, 0, 0);
            var allRows = Enumerable.Range(0, totalRows)
                .Select(i => (Time: startTime.AddHours(i * 8), Rate: 0.0001m + i * 0.000001m))
                .ToList();

            var requestedEndTimes = new List<long>();
            using var client = new HttpClient(new StubHttpMessageHandler(request =>
            {
                var query = ParseQuery(request.RequestUri.Query);
                var endMs = long.Parse(query["endTime"], CultureInfo.InvariantCulture);
                requestedEndTimes.Add(endMs);

                var page = allRows
                    .Where(r => (long)Time.DateTimeToUnixTimeStampMilliseconds(r.Time) <= endMs)
                    .OrderByDescending(r => r.Time)
                    .Take(200)
                    .Select(r => new BybitFundingRateDownloader.BybitFundingRate
                    {
                        Symbol = "USDCUSDT",
                        FundingRate = r.Rate.ToString(CultureInfo.InvariantCulture),
                        FundingRateTimestamp = ((long)Time.DateTimeToUnixTimeStampMilliseconds(r.Time)).ToString(CultureInfo.InvariantCulture)
                    })
                    .ToArray();

                return JsonResponse(page);
            }));

            var endTime = allRows.Last().Time;
            var downloaded = BybitFundingRateDownloader.DownloadFundingHistory(
                client, "USDCUSDT", "linear", endTime, retryBaseDelay: TimeSpan.Zero);

            Assert.AreEqual(expectedRequests, requestedEndTimes.Count);
            Assert.AreEqual(totalRows, downloaded.Count);
            foreach (var row in allRows)
            {
                Assert.AreEqual(row.Rate, downloaded[row.Time]);
            }
        }

        [Test]
        public void DownloadFundingHistoryRetriesTransientHttpAndBybitRateLimitErrors()
        {
            var attempts = 0;
            var timestamp = (long)Time.DateTimeToUnixTimeStampMilliseconds(new DateTime(2023, 9, 6, 16, 0, 0));

            using var client = new HttpClient(new StubHttpMessageHandler(_ =>
            {
                attempts++;
                if (attempts == 1)
                {
                    return new HttpResponseMessage(HttpStatusCode.ServiceUnavailable);
                }
                if (attempts == 2)
                {
                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new StringContent("{\"retCode\":10006,\"retMsg\":\"Too many visits\",\"result\":{}}",
                            Encoding.UTF8, "application/json")
                    };
                }

                return JsonResponse(new[]
                {
                    new BybitFundingRateDownloader.BybitFundingRate
                    {
                        Symbol = "USDCUSDT",
                        FundingRate = "0.00013624",
                        FundingRateTimestamp = timestamp.ToString(CultureInfo.InvariantCulture)
                    }
                });
            }));

            var downloaded = BybitFundingRateDownloader.DownloadFundingHistory(
                client, "USDCUSDT", "linear", new DateTime(2023, 9, 7, 0, 0, 0), retryBaseDelay: TimeSpan.Zero);

            Assert.AreEqual(3, attempts);
            Assert.AreEqual(1, downloaded.Count);
            Assert.AreEqual(0.00013624m, downloaded[new DateTime(2023, 9, 6, 16, 0, 0)]);
        }

        [Test]
        public void DownloadFundingHistoryThrowsOnPermanentFailureWrongSymbolOrStuckPagination()
        {
            var nonRetryableCalls = 0;
            using (var client = new HttpClient(new StubHttpMessageHandler(_ =>
            {
                nonRetryableCalls++;
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("{\"retCode\":10001,\"retMsg\":\"Symbol Invalid\",\"result\":{\"list\":[]}}",
                        Encoding.UTF8, "application/json")
                };
            })))
            {
                Assert.Throws<InvalidOperationException>(() =>
                    BybitFundingRateDownloader.DownloadFundingHistory(
                        client, "USDCUSDT", "linear", new DateTime(2023, 9, 7, 0, 0, 0), retryBaseDelay: TimeSpan.Zero));
                Assert.AreEqual(1, nonRetryableCalls);
            }

            var timestamp = (long)Time.DateTimeToUnixTimeStampMilliseconds(new DateTime(2023, 9, 6, 16, 0, 0));
            using (var client = new HttpClient(new StubHttpMessageHandler(_ => JsonResponse(new[]
            {
                new BybitFundingRateDownloader.BybitFundingRate
                {
                    Symbol = "PERPUSDT",
                    FundingRate = "0.00005039",
                    FundingRateTimestamp = timestamp.ToString(CultureInfo.InvariantCulture)
                }
            }))))
            {
                Assert.Throws<InvalidOperationException>(() =>
                    BybitFundingRateDownloader.DownloadFundingHistory(
                        client, "USDCUSDT", "linear", new DateTime(2023, 9, 7, 0, 0, 0), retryBaseDelay: TimeSpan.Zero));
            }

            // Stuck pagination: full page whose oldest timestamp is after the requested endTime
            var futureTimestamp = (long)Time.DateTimeToUnixTimeStampMilliseconds(new DateTime(2023, 9, 8, 0, 0, 0));
            var stuckPage = Enumerable.Range(0, 200)
                .Select(i => new BybitFundingRateDownloader.BybitFundingRate
                {
                    Symbol = "USDCUSDT",
                    FundingRate = "0.0001",
                    FundingRateTimestamp = (futureTimestamp + i * 1000L).ToString(CultureInfo.InvariantCulture)
                })
                .ToArray();
            using (var client = new HttpClient(new StubHttpMessageHandler(_ => JsonResponse(stuckPage))))
            {
                Assert.Throws<InvalidOperationException>(() =>
                    BybitFundingRateDownloader.DownloadFundingHistory(
                        client, "USDCUSDT", "linear", new DateTime(2023, 9, 7, 0, 0, 0), retryBaseDelay: TimeSpan.Zero));
            }
        }

        [Test]
        [SetCulture("th-TH")]
        public void ReconstructMixedPerpUsdcHistoriesRepairsBothFilesOnceAndSkipsSubsequentRuns()
        {
            var existing = Path.Combine(_folder, "existing");
            var output = Path.Combine(_folder, "output");

            File.WriteAllLines(Path.Combine(existing, "usdcusdt.csv"), new[]
            {
                "20230906 00:00:00,0.0001",
                "20230906 16:00:00,0.00005039",
                "20250115 12:00:00,0.00005",
                "20261215 16:00:00,-0.00011238"
            });

            var bybitRows = new Dictionary<string, (DateTime Time, decimal Rate)[]>
            {
                ["USDCUSDT"] = new[]
                {
                    (new DateTime(2022, 6, 28, 16, 0, 0), 0.0001m),
                    (new DateTime(2023, 3, 11, 17, 0, 0), -0.0012m),
                    (new DateTime(2023, 9, 6, 16, 0, 0), 0.00013624m),
                    (new DateTime(2026, 12, 16, 0, 0, 0), 0.0001m)
                },
                ["PERPUSDT"] = new[]
                {
                    (new DateTime(2023, 9, 6, 0, 0, 0), 0.0001m),
                    (new DateTime(2023, 9, 6, 16, 0, 0), 0.00005039m),
                    (new DateTime(2025, 1, 15, 12, 0, 0), 0.00005m),
                    (new DateTime(2025, 11, 26, 8, 0, 0), -0.0002m)
                }
            };

            var requestCount = 0;
            using var client = new HttpClient(new StubHttpMessageHandler(request =>
            {
                requestCount++;
                var query = ParseQuery(request.RequestUri.Query);
                var symbol = query["symbol"];
                var endMs = long.Parse(query["endTime"], CultureInfo.InvariantCulture);

                var page = bybitRows[symbol]
                    .Where(r => (long)Time.DateTimeToUnixTimeStampMilliseconds(r.Time) <= endMs)
                    .OrderByDescending(r => r.Time)
                    .Select(r => new BybitFundingRateDownloader.BybitFundingRate
                    {
                        Symbol = symbol,
                        FundingRate = r.Rate.ToString(CultureInfo.InvariantCulture),
                        FundingRateTimestamp = ((long)Time.DateTimeToUnixTimeStampMilliseconds(r.Time)).ToString(CultureInfo.InvariantCulture)
                    })
                    .ToArray();

                return JsonResponse(page);
            }));

            // Pass 1: daily run sees corrupted usdcusdt.csv and missing perpusdt.csv
            var ratePerSymbol = new Dictionary<string, Dictionary<DateTime, decimal>>
            {
                ["USDCUSDT"] = new() { [new DateTime(2026, 12, 16, 0, 0, 0)] = 0.0001m }
            };
            var reconstructed = BybitFundingRateDownloader.ReconstructMixedPerpUsdcHistories(
                client, existing, new DateTime(2026, 12, 15), ratePerSymbol, retryBaseDelay: TimeSpan.Zero);

            Assert.AreEqual(2, requestCount);
            CollectionAssert.AreEquivalent(new[] { "USDCUSDT", "PERPUSDT" }, reconstructed);

            foreach (var kvp in ratePerSymbol)
            {
                BybitFundingRateDownloader.SaveContentToFile(output, existing, kvp.Key, kvp.Key, kvp.Value,
                    mergeExisting: !reconstructed.Contains(kvp.Key));
            }

            CollectionAssert.AreEqual(new[]
            {
                "20220628 16:00:00,0.0001",
                "20230311 17:00:00,-0.0012",
                "20230906 16:00:00,0.00013624",
                "20261216 00:00:00,0.0001"
            }, File.ReadAllLines(Path.Combine(output, "usdcusdt.csv")));

            CollectionAssert.AreEqual(new[]
            {
                "20230906 00:00:00,0.0001",
                "20230906 16:00:00,0.00005039",
                "20250115 12:00:00,0.00005",
                "20251126 08:00:00,-0.0002"
            }, File.ReadAllLines(Path.Combine(output, "perpusdt.csv")));

            // Pass 2: next daily run against the repaired folder makes zero reconstruction requests
            requestCount = 0;
            var nextDayRates = new Dictionary<string, Dictionary<DateTime, decimal>>
            {
                ["USDCUSDT"] = new() { [new DateTime(2026, 12, 16, 8, 0, 0)] = 0.0001m }
            };
            var secondReconstructed = BybitFundingRateDownloader.ReconstructMixedPerpUsdcHistories(
                client, output, new DateTime(2026, 12, 16), nextDayRates, retryBaseDelay: TimeSpan.Zero);

            Assert.AreEqual(0, requestCount);
            Assert.IsEmpty(secondReconstructed);
        }

        private static HttpResponseMessage JsonResponse(BybitFundingRateDownloader.BybitFundingRate[] list)
        {
            var payload = new
            {
                retCode = 0,
                retMsg = "OK",
                result = new
                {
                    category = "linear",
                    list
                }
            };
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(JsonConvert.SerializeObject(payload), Encoding.UTF8, "application/json")
            };
        }

        private static Dictionary<string, string> ParseQuery(string query)
        {
            return query.TrimStart('?')
                .Split('&', StringSplitOptions.RemoveEmptyEntries)
                .Select(part => part.Split('=', 2))
                .ToDictionary(parts => parts[0], parts => parts.Length > 1 ? Uri.UnescapeDataString(parts[1]) : string.Empty);
        }

        private sealed class StubHttpMessageHandler : HttpMessageHandler
        {
            private readonly Func<HttpRequestMessage, HttpResponseMessage> _handler;

            public StubHttpMessageHandler(Func<HttpRequestMessage, HttpResponseMessage> handler)
            {
                _handler = handler;
            }

            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                return Task.FromResult(_handler(request));
            }
        }

        private void Save(string exchangeSymbol, DateTime time, decimal rate)
        {
            BybitFundingRateDownloader.SaveContentToFile(
                Path.Combine(_folder, "output"),
                Path.Combine(_folder, "existing"),
                exchangeSymbol,
                BybitFundingRateDownloader.GetLeanTicker(exchangeSymbol, LeanTickersByMarketTicker),
                new Dictionary<DateTime, decimal> { [time] = rate });
        }

        private string WriteSymbolPropertiesDatabase(params string[] rows)
        {
            var directory = Path.Combine(_folder, "symbol-properties");
            Directory.CreateDirectory(directory);
            var file = Path.Combine(directory, "symbol-properties-database.csv");
            File.WriteAllLines(file, new[] { "market,symbol,type,description,quote_currency,contract_multiplier,minimum_price_variation,lot_size,market_ticker,minimum_order_size,price_magnifier,strike_multiplier" }.Concat(rows));
            return file;
        }

        private static KeyValuePair<SecurityDatabaseKey, SymbolProperties> Entry(string market, string ticker,
            SecurityType securityType, string marketTicker)
        {
            return new KeyValuePair<SecurityDatabaseKey, SymbolProperties>(
                new SecurityDatabaseKey(market, ticker, securityType),
                new SymbolProperties(ticker, "USDT", 1, 0.0001m, 1, marketTicker));
        }
    }
}
