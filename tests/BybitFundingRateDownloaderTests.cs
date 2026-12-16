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
using System.IO;
using System.Linq;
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
