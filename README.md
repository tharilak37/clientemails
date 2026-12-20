# clientemails
Find websites for your keywords, then their contact pages and email addresses.. Made for Domain Flippers!

#Try Online!
[Ruleinternet.com
](https://ruleinternet.com/)
Note: Due to server fee, the online tool has some usage limits.
Use Windows app or Python code to run it locally (No Limits)

#Run the Windows exe (CLI)
Run ClientEMAIL.EXE, just follow the prompts
If you feel the app is stuck when it checks emails, just hit enter

#Run from Python code
Run
pip install requests
pip install curl_cffi
and 
python app.py
Just run it and answer the questions
Or pass arguments to skip the questions:
       Eg -  python app.py --keyword "web hosting" --keyword "vps hosting" --suffixes "contact" --pages 5

#How it works
  1. Find websites from SERP
  2. opens the homepage - menu/footer links usually reveal the contact page
  3. if not: tries common paths (/contact, /contact-us ...), then read the sitemaps
  4. reads the contact page(s) + homepage + about / support / privacy pages IN ONE PARALLEL ROUND
     (every request is limited by the site's time budget, so a slow site can never hang the run
     and whatever was already found is kept)

Thanks!
By @Blogerwiki Of Namepros!

Donations❤ - https://www.paypal.com/donate/?hosted_button_id=9MMFYZY8J62C4
