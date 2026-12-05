%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% uethesis.cls
%% Author : Iftikhar Ahmed
%% Created: 09/02/2025
%% Version: 1.0
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

\NeedsTeXFormat{LaTeX2e}
\ProvidesClass{uethesis}[09/02/2025 v1.1 University of Europe for Applied Sciences Latex Class]

% --------------------------------------------------
% Load the base class
% --------------------------------------------------
\LoadClass[a4paper,12pt]{report}

% --------------------------------------------------
% Required packages
% --------------------------------------------------
\RequirePackage{geometry}
\RequirePackage{fancyhdr}
\RequirePackage{graphicx}
\RequirePackage{titlesec}
\RequirePackage[nottoc]{tocbibind} % Don't list the ToC itself in the ToC
\RequirePackage[utf8]{inputenc}
\RequirePackage[T1]{fontenc}
% Clickable PDF links; all black (UE scientific style — no blue link colour).
\RequirePackage[colorlinks=true,linkcolor=black,citecolor=black,urlcolor=black,filecolor=black]{hyperref}
\RequirePackage{natbib}          % Harvard style citations
\RequirePackage{setspace}
\RequirePackage{caption}
\RequirePackage{tocloft}
\RequirePackage{etoolbox}
\RequirePackage{xcolor}
\RequirePackage{ifthen}
\RequirePackage{array}
\RequirePackage{tabularx}
\RequirePackage{booktabs}
\newcolumntype{Y}{>{\raggedright\arraybackslash}X}
\newcolumntype{P}[1]{>{\raggedright\arraybackslash}p{#1}}

% --------------------------------------------------
% Page geometry and margins
% --------------------------------------------------
\geometry{
  left=3cm,
  right=3cm,
  top=2.5cm,
  bottom=2.5cm
}

% --------------------------------------------------
% Header and footer
% --------------------------------------------------
\pagestyle{fancy}
\fancyhf{}               % Clear header/footer
\renewcommand{\headrulewidth}{0pt}
\fancyfoot[C]{\thepage}  % Center page number in the footer

% --------------------------------------------------
% Line spacing
% --------------------------------------------------
\setstretch{1.25}

% --------------------------------------------------
% Rename "Contents" to "Table of Contents"
% --------------------------------------------------
\renewcommand{\contentsname}{Table of Contents}

% --------------------------------------------------
% Table of Contents and numbering
% --------------------------------------------------
% Front matter -> roman page numbers
\newcommand{\frontmatter}{%
  \pagenumbering{roman}%
}

% Main matter -> arabic page numbers
\newcommand{\mainmatter}{%
  \clearpage
  \pagenumbering{arabic}%
}

% --------------------------------------------------
% Chapter heading: number and title on the same line
% Unnumbered front-matter titles (Abstract, declarations) use block, no hang indent
% --------------------------------------------------
\titleformat{\chapter}[hang]
  {\bfseries\Huge}
  {\chaptername\ \thechapter\quad}
  {0pt}{\Huge}
\titleformat{name=\chapter,numberless}[block]
  {\bfseries\Huge\raggedright}
  {}
  {0pt}
  {}
\titlespacing*{name=\chapter,numberless}{0pt}{0pt}{1.2em}

% --------------------------------------------------
% Figures and Tables numbering
% --------------------------------------------------
\renewcommand{\thetable}{\thechapter.\arabic{table}}
\renewcommand{\thefigure}{\thechapter.\arabic{figure}}

% Captions: tables above, figures below
\captionsetup[table]{position=above}
\captionsetup[figure]{position=below}

% --------------------------------------------------
% Harvard citation style
% --------------------------------------------------
\bibliographystyle{agsm}  % Harvard style

% --------------------------------------------------
% Hard-coded University Info
% --------------------------------------------------
\newcommand{\universityname}{University of Europe for Applied Sciences, Potsdam}
\newcommand{\universitylogo}{ue-logo.pdf}

% --------------------------------------------------
% User-settable info
% --------------------------------------------------
\newcommand{\thesistitle}{}
\newcommand{\thesisauthor}{}
\newcommand{\matriculation}{}
\newcommand{\firstsupervisor}{}
\newcommand{\secondsupervisor}{}
\newcommand{\submissiondate}{}
\newcommand{\department}{}
\newcommand{\major}{}
\newcommand{\degree}{}
\newcommand{\theabstract}{} % User will redefine this in the main file

% --------------------------------------------------
% Abstract printing macro
% --------------------------------------------------
\newcommand{\printabstract}{%
  \ifx\theabstract\empty
    % Do nothing if abstract is empty
  \else
    \chapter*{Abstract}%
    \addcontentsline{toc}{chapter}{Abstract}%
    \theabstract%
  \fi
}

% --------------------------------------------------
% Title page macro (Updated order & text size)
% --------------------------------------------------
\newcommand{\makethesistitle}{%
  \begin{titlepage}
    \centering
    
    % Thesis title at the top
    {\Huge \bfseries \thesistitle}\par\vspace{2cm}
    
    % Slightly larger university logo
    \includegraphics[width=0.75\textwidth]{\universitylogo}\\[2cm]
    
    % Author
    \ifx\thesisauthor\empty
      % do nothing
    \else
      {\large \textbf{Author:} \thesisauthor}\\[0.5cm]
    \fi

    % Matriculation
    \ifx\matriculation\empty
      % do nothing
    \else
      {\large \textbf{Matriculation:} \matriculation}\\[0.5cm]
    \fi
    
    % Degree with major
    \ifx\degree\empty
      {\large \textbf{Degree:} Thesis}\\[0.5cm]
    \else
      {\large \textbf{Degree:} \degree}\\[0.5cm]
    \fi
    
    % First supervisor
    \ifx\firstsupervisor\empty
      % do nothing
    \else
      {\large \textbf{First Supervisor:} \firstsupervisor}\\[0.5cm]
    \fi
    
    % Second supervisor
    \ifx\secondsupervisor\empty
      % do nothing
    \else
      {\large \textbf{Second Supervisor:} \secondsupervisor}\\[0.5cm]
    \fi
    
    % Bottom aligned: Larger Department & University Name
    \vfill
    \ifx\submissiondate\empty
      % do nothing
    \else
      {\large \textbf{Submission Date:} \submissiondate}\\
    \fi
    {\Large \textbf{\department}\par} % Increased text size
    {\Large \textbf{\universityname}}  % Increased text size
    
  \end{titlepage}
}

% --------------------------------------------------
% Author declaration (Handreichung affidavit wording; UE name)
% --------------------------------------------------
\newcommand{\authordeclaration}{%
\chapter*{Author Declaration}
\thispagestyle{empty}
\normalsize
\setlength{\parindent}{0pt}
I hereby declare that the work presented in this thesis is entirely my own.
Where I have consulted the works of others, this is always clearly stated, with the consulted sources being individually named in the bibliography.
The work at hand has not been presented for a degree at any other educational institution.
It does not include material which to a substantial extent has been part of any other assignment for the duration of my studies at the University of Europe for Applied Sciences and has not yet been published.

\vspace{2.2cm}
\noindent Signature: \rule{6.2cm}{0.4pt}\hspace{1.5cm}Date: \rule{4.8cm}{0.4pt}
}

% --------------------------------------------------
% Declaration on AI Usage (official Rand/UE form, filled in this PDF)
% --------------------------------------------------
\newcommand{\aideclaration}{%
\chapter*{Declaration on AI Usage}
\thispagestyle{empty}
\addcontentsline{toc}{chapter}{Declaration on AI Usage}
\normalsize
\setlength{\parindent}{0pt}
\setlength{\parskip}{0.45em}

% Identity block: equal label widths, values left-aligned on one baseline
\noindent
\renewcommand{\arraystretch}{1.5}
\begin{tabularx}{\textwidth}{@{}p{2.9cm} X p{2.9cm} X@{}}
\textbf{Family Name:} & Jadhav &
\textbf{First Name:} & Ritesh Rakesh \\
\textbf{Student ID:} & 35117821 &
\textbf{Degree:} & M.Sc.\ Data Science \\
\end{tabularx}

\vspace{0.65em}
\noindent\textbf{Title of the exam:}\\[0.3em]
When Semantic Job Matching Helps, and When It Does Not: A Case Study on DataForge

\vspace{0.35em}
\noindent I have used the following artificial intelligence (AI)-based tools in the creation of my work:
\begin{enumerate}
  \setlength{\itemsep}{0.35em}
  \setlength{\parsep}{0pt}
  \item Cursor IDE agent (Composer)
  \item OpenAI API (embeddings + LLM enrichment)
  \item ChatGPT (occasional wording / debugging help)
\end{enumerate}

\noindent I further declare that
\begin{itemize}
  \setlength{\itemsep}{0.4em}
  \setlength{\parsep}{0pt}
  \item \textbf{[X]}~~I have actively informed myself about the performance and limitations of the above-mentioned AI tools,
  \item \textbf{[X]}~~I have marked / disclosed the use of the above-mentioned AI tools in this declaration,
  \item \textbf{[X]}~~I have checked that the content generated with the help of the above-mentioned AI tools and adopted by me is actually accurate,
  \item \textbf{[X]}~~I am aware that, as the author of this work, I am responsible for the information and statements made in it.
\end{itemize}

\noindent I have used the AI-based tools mentioned above as shown in the table below.

\vspace{0.55em}
\noindent
\setlength{\tabcolsep}{6pt}
\renewcommand{\arraystretch}{1.45}
\begin{tabularx}{\textwidth}{|
  >{\raggedright\arraybackslash}X|
  >{\raggedright\arraybackslash}X|
  >{\raggedright\arraybackslash}X|
  >{\raggedright\arraybackslash}X|}
\hline
\textbf{AI-based support tool} &
\textbf{Usage} &
\textbf{Parts affected} &
\textbf{Remarks} \tabularnewline
\hline
Cursor IDE (Composer) &
Drafting; LaTeX edits; figure/table layout &
Chapters 1--7; paper; Overleaf &
Rewritten by me \tabularnewline
\hline
OpenAI embeddings API &
Semantic vectors for ranking under test &
Methodology \& Results (RQ1--RQ2) &
Method under test \tabularnewline
\hline
OpenAI LLM API &
Field extraction (40-job sample) &
Methodology \& Results (RQ3) &
Checked vs human \tabularnewline
\hline
ChatGPT (occasional) &
Wording help; code/debug notes &
Draft passages; scripts &
Author responsible \tabularnewline
\hline
\end{tabularx}
\renewcommand{\arraystretch}{1.0}

\vspace{1.0em}
\noindent AI tools helped with drafting and evaluation software.
I did not submit raw AI text as the final thesis.
Citations were checked against sources I read.
Final responsibility for content is mine.

\vspace{1.5em}
\noindent\textbf{Place, date, signature of the student}\\[1.0em]
\noindent Place: Berlin / Potsdam\hspace{2.0cm}Date: \rule{5.0cm}{0.4pt}\\[1.35em]
\noindent Signature: \rule{\dimexpr\textwidth-2.35cm\relax}{0.4pt}
\clearpage
}

% --------------------------------------------------
% List of abbreviations (special terms only)
% --------------------------------------------------
\newcommand{\listofabbreviations}{%
\chapter*{List of Abbreviations}
\addcontentsline{toc}{chapter}{List of Abbreviations}
\begin{description}
  \item[BA] Bundesagentur f\"ur Arbeit (Federal Employment Agency)
  \item[BM25] Best Matching 25 (sparse retrieval ranking function)
  \item[CI] Confidence interval
  \item[DSR] Design science research
  \item[EURES] European Employment Services
  \item[GDPR] General Data Protection Regulation
  \item[IR] Information retrieval
  \item[JD] Job description / job advert text
  \item[LLM] Large language model
  \item[nDCG] Normalised discounted cumulative gain
  \item[P@k] Precision at cut-off k
  \item[R@k] Recall at cut-off k
  \item[RQ] Research question
  \item[TF-IDF] Term frequency--inverse document frequency
\end{description}
}

% --------------------------------------------------
% Begin thesis command
% --------------------------------------------------
% 1) Title page
% 2) Front matter (roman numbering)
% 3) Author Declaration
% 4) Abstract (printed by \printabstract, which also adds it to the ToC)
% 5) Table of Contents, then Lists of Tables & Figures (on separate pages)
% 6) Switch to main matter (arabic numbering)
\newcommand{\beginthesis}{%
  \makethesistitle
  \frontmatter
  \authordeclaration
  \clearpage
  \aideclaration
  \clearpage
  \printabstract
  \clearpage
  \tableofcontents
  \clearpage
  \listoftables
  \clearpage
  \listoffigures
  \clearpage
  \listofabbreviations
  \mainmatter
}

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% End of Class File
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
