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
        [TestCase("1000PEPEUSDT", "1000PEPEUSDT")]
        public void MapsTheExchangeSymbolToTheLeanTicker(string exchangeSymbol, string expectedLeanTicker)
        {
            Assert.AreEqual(expectedLeanTicker, BybitFundingRateDownloader.GetLeanTicker(exchangeSymbol, LeanTickersByMarketTicker));
        }

        [Test]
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

        private static KeyValuePair<SecurityDatabaseKey, SymbolProperties> Entry(string market, string ticker,
            SecurityType securityType, string marketTicker)
        {
            return new KeyValuePair<SecurityDatabaseKey, SymbolProperties>(
                new SecurityDatabaseKey(market, ticker, securityType),
                new SymbolProperties(ticker, "USDT", 1, 0.0001m, 1, marketTicker));
        }
    }
}
