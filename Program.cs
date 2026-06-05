using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;

class Program
{
    static readonly object lockObject = new object();
    static readonly Mutex mutex = new Mutex();
    static readonly SemaphoreSlim counterSemaphore = new SemaphoreSlim(1, 1);

    static readonly object journalLock = new object();
    static readonly Mutex totalMutex = new Mutex();
    static readonly SemaphoreSlim workLimitSemaphore = new SemaphoreSlim(3, 3);

    static async Task Main()
    {
        Console.OutputEncoding = System.Text.Encoding.UTF8;

        Console.WriteLine("ЛАБОРАТОРНАЯ РАБОТА №2");
        Console.WriteLine("ВАРИАНТ 3");
        Console.WriteLine();

        RunTask11();

        Console.WriteLine();
        Console.WriteLine("==============================================");
        Console.WriteLine();

        RunTask12();

        Console.WriteLine();
        Console.WriteLine("==============================================");
        Console.WriteLine();

        RunTask2Sync();

        Console.WriteLine();
        Console.WriteLine("==============================================");
        Console.WriteLine();

        await RunTask2Async();
    }

    static void RunTask11()
    {
        Console.WriteLine("ЗАДАНИЕ 1.1");
        Console.WriteLine("Подсчёт простых чисел от 1 до 10000 в нескольких потоках");
        Console.WriteLine();

        int maxNumber = 10000;
        int threadCount = 4;

        RunPrimeVersionWithLock(maxNumber, threadCount);

        Console.WriteLine();

        RunPrimeVersionWithMutex(maxNumber, threadCount);

        Console.WriteLine();

        RunPrimeVersionWithSemaphore(maxNumber, threadCount);
    }

    static bool IsPrime(int number)
    {
        if (number < 2)
            return false;

        for (int i = 2; i <= Math.Sqrt(number); i++)
        {
            if (number % i == 0)
                return false;
        }

        return true;
    }

    static void RunPrimeVersionWithLock(int maxNumber, int threadCount)
    {
        Console.WriteLine("Версия 1: lock");

        int primeCount = 0;
        Thread[] threads = new Thread[threadCount];

        Stopwatch stopwatch = Stopwatch.StartNew();

        int partSize = maxNumber / threadCount;

        for (int i = 0; i < threadCount; i++)
        {
            int threadNumber = i + 1;
            int start = i * partSize + 1;
            int end = (i == threadCount - 1) ? maxNumber : (i + 1) * partSize;

            threads[i] = new Thread(() =>
            {
                for (int number = start; number <= end; number++)
                {
                    if (number % 1000 == 0)
                    {
                        lock (lockObject)
                        {
                            Console.WriteLine($"Поток {threadNumber}: обрабатывает число {number}");
                        }
                    }

                    if (IsPrime(number))
                    {
                        lock (lockObject)
                        {
                            primeCount++;
                        }
                    }
                }
            });

            threads[i].Start();
        }

        foreach (Thread thread in threads)
        {
            thread.Join();
        }

        stopwatch.Stop();

        Console.WriteLine($"Количество простых чисел: {primeCount}");
        Console.WriteLine($"Время выполнения: {stopwatch.ElapsedMilliseconds} мс");
    }

    static void RunPrimeVersionWithMutex(int maxNumber, int threadCount)
    {
        Console.WriteLine("Версия 2: Mutex");

        int primeCount = 0;
        Thread[] threads = new Thread[threadCount];

        Stopwatch stopwatch = Stopwatch.StartNew();

        int partSize = maxNumber / threadCount;

        for (int i = 0; i < threadCount; i++)
        {
            int threadNumber = i + 1;
            int start = i * partSize + 1;
            int end = (i == threadCount - 1) ? maxNumber : (i + 1) * partSize;

            threads[i] = new Thread(() =>
            {
                for (int number = start; number <= end; number++)
                {
                    if (number % 1000 == 0)
                    {
                        mutex.WaitOne();
                        try
                        {
                            Console.WriteLine($"Поток {threadNumber}: обрабатывает число {number}");
                        }
                        finally
                        {
                            mutex.ReleaseMutex();
                        }
                    }

                    if (IsPrime(number))
                    {
                        mutex.WaitOne();
                        try
                        {
                            primeCount++;
                        }
                        finally
                        {
                            mutex.ReleaseMutex();
                        }
                    }
                }
            });

            threads[i].Start();
        }

        foreach (Thread thread in threads)
        {
            thread.Join();
        }

        stopwatch.Stop();

        Console.WriteLine($"Количество простых чисел: {primeCount}");
        Console.WriteLine($"Время выполнения: {stopwatch.ElapsedMilliseconds} мс");
    }

    static void RunPrimeVersionWithSemaphore(int maxNumber, int threadCount)
    {
        Console.WriteLine("Версия 3: SemaphoreSlim");

        int primeCount = 0;
        Thread[] threads = new Thread[threadCount];

        Stopwatch stopwatch = Stopwatch.StartNew();

        int partSize = maxNumber / threadCount;

        for (int i = 0; i < threadCount; i++)
        {
            int threadNumber = i + 1;
            int start = i * partSize + 1;
            int end = (i == threadCount - 1) ? maxNumber : (i + 1) * partSize;

            threads[i] = new Thread(() =>
            {
                for (int number = start; number <= end; number++)
                {
                    if (number % 1000 == 0)
                    {
                        counterSemaphore.Wait();
                        try
                        {
                            Console.WriteLine($"Поток {threadNumber}: обрабатывает число {number}");
                        }
                        finally
                        {
                            counterSemaphore.Release();
                        }
                    }

                    if (IsPrime(number))
                    {
                        counterSemaphore.Wait();
                        try
                        {
                            primeCount++;
                        }
                        finally
                        {
                            counterSemaphore.Release();
                        }
                    }
                }
            });

            threads[i].Start();
        }

        foreach (Thread thread in threads)
        {
            thread.Join();
        }

        stopwatch.Stop();

        Console.WriteLine($"Количество простых чисел: {primeCount}");
        Console.WriteLine($"Время выполнения: {stopwatch.ElapsedMilliseconds} мс");
    }

    static void RunTask12()
    {
        Console.WriteLine("ЗАДАНИЕ 1.2");
        Console.WriteLine("Обработка 15 наборов чисел с ограничением числа потоков");
        Console.WriteLine();

        string filePath = "data_sets.csv";

        CreateDataFileIfNotExists(filePath);

        List<int[]> dataSets = LoadDataSets(filePath);

        List<string> journal = new List<string>();
        int totalSum = 0;

        Thread[] threads = new Thread[dataSets.Count];

        Stopwatch stopwatch = Stopwatch.StartNew();

        for (int i = 0; i < dataSets.Count; i++)
        {
            int setNumber = i + 1;
            int[] numbers = dataSets[i];

            threads[i] = new Thread(() =>
            {
                workLimitSemaphore.Wait();

                try
                {
                    int sum = numbers.Sum();
                    int threadId = Thread.CurrentThread.ManagedThreadId;

                    lock (journalLock)
                    {
                        journal.Add($"Набор {setNumber}: сумма = {sum}, поток = {threadId}");
                    }

                    totalMutex.WaitOne();
                    try
                    {
                        totalSum += sum;
                    }
                    finally
                    {
                        totalMutex.ReleaseMutex();
                    }

                    Thread.Sleep(100);
                }
                finally
                {
                    workLimitSemaphore.Release();
                }
            });

            threads[i].Start();
        }

        foreach (Thread thread in threads)
        {
            thread.Join();
        }

        stopwatch.Stop();

        Console.WriteLine("Результаты обработки наборов:");

        foreach (string record in journal.OrderBy(x => x))
        {
            Console.WriteLine(record);
        }

        Console.WriteLine();
        Console.WriteLine($"Общий итог по всем наборам: {totalSum}");
        Console.WriteLine($"Время выполнения: {stopwatch.ElapsedMilliseconds} мс");
    }

    static void CreateDataFileIfNotExists(string filePath)
    {
        if (File.Exists(filePath))
            return;

        Random random = new Random(3);

        List<string> lines = new List<string>();

        for (int i = 0; i < 15; i++)
        {
            List<int> numbers = new List<int>();

            for (int j = 0; j < 100; j++)
            {
                numbers.Add(random.Next(1, 101));
            }

            lines.Add(string.Join(";", numbers));
        }

        File.WriteAllLines(filePath, lines);

        Console.WriteLine("Файл с наборами данных создан: " + filePath);
    }

    static List<int[]> LoadDataSets(string filePath)
    {
        List<int[]> dataSets = new List<int[]>();

        string[] lines = File.ReadAllLines(filePath);

        foreach (string line in lines)
        {
            int[] numbers = line
                .Split(';')
                .Select(int.Parse)
                .ToArray();

            dataSets.Add(numbers);
        }

        return dataSets;
    }

    static void RunTask2Sync()
    {
        Console.WriteLine("ЗАДАНИЕ 2");
        Console.WriteLine("Версия 1: последовательные HTTP-запросы без async/await");
        Console.WriteLine();

        string[] urls =
        {
            "https://jsonplaceholder.typicode.com/posts/1",
            "https://jsonplaceholder.typicode.com/users/1",
            "https://jsonplaceholder.typicode.com/todos/1"
        };

        using HttpClient client = new HttpClient();

        Stopwatch stopwatch = Stopwatch.StartNew();

        try
        {
            for (int i = 0; i < urls.Length; i++)
            {
                Console.WriteLine($"Запрос {i + 1}: {urls[i]}");

                HttpResponseMessage response = client.GetAsync(urls[i]).Result;

                response.EnsureSuccessStatusCode();

                string json = response.Content.ReadAsStringAsync().Result;

                Console.WriteLine("JSON-ответ:");
                Console.WriteLine(json);
                Console.WriteLine();
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine("Ошибка при выполнении HTTP-запроса:");
            Console.WriteLine(ex.Message);
        }

        stopwatch.Stop();

        Console.WriteLine($"Общее время последовательных запросов: {stopwatch.ElapsedMilliseconds} мс");
    }

    static async Task RunTask2Async()
    {
        Console.WriteLine("ЗАДАНИЕ 2");
        Console.WriteLine("Версия 2: асинхронные HTTP-запросы с async/await");
        Console.WriteLine();

        string[] urls =
        {
            "https://jsonplaceholder.typicode.com/posts/1",
            "https://jsonplaceholder.typicode.com/users/1",
            "https://jsonplaceholder.typicode.com/todos/1"
        };

        using HttpClient client = new HttpClient();

        Stopwatch stopwatch = Stopwatch.StartNew();

        try
        {
            Task<string>[] tasks = urls
                .Select(url => LoadJsonAsync(client, url))
                .ToArray();

            string[] results = await Task.WhenAll(tasks);

            for (int i = 0; i < results.Length; i++)
            {
                Console.WriteLine($"Ответ {i + 1}:");
                Console.WriteLine(results[i]);
                Console.WriteLine();
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine("Ошибка при выполнении асинхронного HTTP-запроса:");
            Console.WriteLine(ex.Message);
        }

        stopwatch.Stop();

        Console.WriteLine($"Общее время асинхронных запросов: {stopwatch.ElapsedMilliseconds} мс");

        Console.WriteLine();
        Console.WriteLine("Пояснение:");
        Console.WriteLine("В последовательной версии запросы выполняются один за другим.");
        Console.WriteLine("В асинхронной версии запросы запускаются одновременно, а программа ожидает завершения всех через Task.WhenAll().");
    }

    static async Task<string> LoadJsonAsync(HttpClient client, string url)
    {
        HttpResponseMessage response = await client.GetAsync(url);

        response.EnsureSuccessStatusCode();

        return await response.Content.ReadAsStringAsync();
    }
}